//! The runner of the device variant in the [model](crate::model) of a session: one pool of
//! receive buffers for the reader, the queues, the handlers and the held deliveries.
//!
//! With `keep_reading` off it is `runner.rs` as it is today: the reader takes a buffer whenever one
//! is free and reads only while it holds one, and a copy for a second subscription comes before
//! the next read.

use std::vec::Vec;

extern crate std;

use crate::fixed::state::shares;
use crate::model::{Config, Msg, Rule, Runner, State, Step, breaks, holds};

struct Device;

/// The buffers in the queues, the handlers, the held deliveries and a packet being copied.
fn used(state: &State) -> usize {
    state.queues.iter().map(Vec::len).sum::<usize>()
        + state.handlers.iter().map(|h| h.held.len()).sum::<usize>()
        + state.held.len()
        + usize::from(state.copying.is_some())
}

/// Whether one more delivery may take a buffer. Under the rule the last one is the reader's.
fn room(config: &Config, state: &State, msg: Msg) -> bool {
    let limit = usize::from(config.buffers) - usize::from(config.rule.keep_reading);
    let q0 = state.queues.iter().flatten().filter(|m| !m.q1).count()
        + state
            .handlers
            .iter()
            .flat_map(|h| &h.held)
            .filter(|(q1, _)| !q1)
            .count();
    used(state) < limit
        && (msg.q1
            || config
                .rule
                .buffer_q0
                .is_none_or(|most| q0 < usize::from(most)))
}

/// Whether the head of `sub`'s queue may go to a handler now.
fn handable(config: &Config, state: &State, sub: usize) -> bool {
    let q0_held = state
        .handlers
        .iter()
        .flat_map(|h| &h.held)
        .filter(|(q1, _)| !q1)
        .count();
    state.queues[sub].first().is_some_and(|msg| {
        msg.q1
            || config
                .rule
                .handler_q0
                .is_none_or(|most| q0_held < usize::from(most))
    })
}

/// Queues a delivery, which wakes the subscription's stream. The core asks the stream's hint
/// before it polls: one that a delivery waits for a place hides is left with its waker spent.
fn push(config: &Config, state: &mut State, sub: u8, msg: Msg) {
    let at = usize::from(sub);
    state.queues[at].push(msg);
    // A handler that runs polls its stream again by itself once it ends.
    let busy = state.handlers.iter().filter(|h| h.sub == sub).count();
    let served = !config.embassy || state.opened == config.subs;
    if config.rule.hint_hides_blocked
        && served
        && busy < usize::from(config.workers)
        && !handable(config, state, at)
    {
        state.asleep |= 1 << sub;
    }
}

/// Routes a delivery that has its buffer.
fn place(config: &Config, state: &mut State, msg: Msg) {
    // A persistent session's server sends before the subscription is in the table.
    if !state.joined(msg.sub) {
        if msg.q1 {
            state.held.push(msg);
        }
    } else if msg.fan && state.joined(1) {
        state.copying = Some(msg);
    } else {
        push(config, state, msg.sub, Msg { fan: false, ..msg });
    }
}

impl Runner for Device {
    const HEAP: bool = false;

    fn may_read(config: &Config, state: &State) -> bool {
        state.copying.is_none()
            && if config.rule.keep_reading {
                state.rx.is_none()
            } else {
                state.has
            }
    }

    fn read(config: &Config, state: &mut State, msg: Msg) {
        if config.rule.keep_reading {
            state.rx = Some(msg);
        } else {
            state.has = false;
            place(config, state, msg);
        }
    }

    fn settle(config: &Config, state: &mut State) {
        if config.rule.keep_reading {
            if let Some(msg) = state.rx
                && state.copying.is_none()
                && (room(config, state, msg) || (!msg.q1 && !state.joined(msg.sub)))
            {
                state.rx = None;
                place(config, state, msg);
            }
        } else if !state.has && state.copying.is_none() && used(state) < usize::from(config.buffers)
        {
            state.has = true;
        }
    }

    fn steps(
        config: &Config,
        state: &State,
        out: &mut Vec<(Step, State)>,
    ) -> Result<(), &'static str> {
        // A place was freed, and the stream that waited for it has no waker to hear of it.
        let forgotten = (0..state.queues.len())
            .any(|sub| state.asleep & (1 << sub) != 0 && handable(config, state, sub));
        if forgotten {
            return Err("a delivery waits that nobody is told of");
        }
        let awaited = config.rule.keep_reading && state.awaited::<Self>(config) != 0;
        // The one publish that wants a buffer: the copy, or what the reader read.
        let wants = state.copying.or(state.rx);
        let free = state.copying.is_some()
            && if config.rule.keep_reading {
                wants.is_some_and(|msg| room(config, state, msg))
            } else {
                used(state) < usize::from(config.buffers)
            };
        if free && let Some(msg) = state.copying {
            let mut next = state.clone();
            next.copying = None;
            let copy = next.copy_for_second(msg);
            push(config, &mut next, 1, copy);
            push(config, &mut next, 0, Msg { fan: false, ..msg });
            out.push((Step::Copy, next));
        }
        let Some(msg) = wants else { return Ok(()) };
        if !awaited || room(config, state, msg) {
            return Ok(());
        }
        if !msg.q1 && config.rule.drop_q0 {
            let mut next = state.clone();
            if state.copying.is_some() {
                next.copying = None;
                push(config, &mut next, 0, Msg { fan: false, ..msg });
            } else {
                next.rx = None;
            }
            out.push((Step::Drop(msg), next));
        } else if msg.q1 && config.rule.evict_q0 {
            // The oldest `QoS` 0 delivery of any queue gives its buffer up.
            for (sub, queue) in state.queues.iter().enumerate() {
                if let Some(at) = queue.iter().position(|m| !m.q1) {
                    let mut next = state.clone();
                    let gone = next.queues[sub].remove(at);
                    out.push((Step::Drop(gone), next));
                }
            }
        }
        Ok(())
    }
}

/// The rule as the design states it, with an eviction and the `QoS` 0 limit that closes the
/// corner: one buffer below the receive maximum, and one `QoS` 0 delivery in handlers at once.
const CLOSED: Rule = Rule {
    keep_reading: true,
    drop_q0: true,
    evict_q0: true,
    park_behind: false,
    handler_q0: Some(1),
    buffer_q0: None,
    reserve_id: false,
    release_at_join: true,
    hint_hides_blocked: false,
};

/// `rule` over `buffers` with the receive maximum `rmax`.
const fn device(rule: Rule, buffers: u8, rmax: u8) -> Config {
    Config {
        buffers,
        rmax,
        rule,
        ..Config::TODAY
    }
}

/// The closed rule over `buffers`, shared out as the crate shares them.
fn split(buffers: u8) -> Config {
    let shares = shares(usize::from(buffers));
    let narrow = |share| u8::try_from(share).expect("a model's pool fits a u8");
    let rule = Rule {
        handler_q0: Some(narrow(shares.handlers_qos0)),
        ..CLOSED
    };
    device(rule, buffers, narrow(shares.server))
}

// Today's code. The crate stalls in both of these orders against a real server.

#[test]
fn today_a_start_stalls_on_a_full_queue() {
    breaks::<Device>(
        &Config {
            subs: 2,
            publishes: 0,
            ..Config::TODAY
        },
        "SUBACK",
    );
}

#[test]
fn today_a_publishing_handler_stalls_a_running_service() {
    breaks::<Device>(&Config::TODAY, "PUBACK");
}

#[test]
fn today_held_deliveries_are_overtaken_on_a_resumed_session() {
    // The closed rule with the held deliveries left to the SUBACK, as they are today.
    let config = Config {
        resumed: true,
        publishes: 0,
        ..device(CLOSED, 3, 1)
    };
    holds::<Device>(&config);
    let as_today = Rule {
        release_at_join: false,
        ..CLOSED
    };
    breaks::<Device>(
        &Config {
            rule: as_today,
            ..config
        },
        "overtook",
    );
    // The same order comes of a connection lost under a session that started clean.
    let lost = Config {
        resumed: false,
        drops: 1,
        ..config
    };
    holds::<Device>(&lost);
    breaks::<Device>(
        &Config {
            rule: as_today,
            ..lost
        },
        "overtook",
    );
}

// The design as stated: keep reading, drop QoS 0, receive maximum one below the buffers.

const STATED: Rule = Rule {
    evict_q0: false,
    handler_q0: None,
    ..CLOSED
};

#[test]
fn the_stated_rule_stops_at_a_start_without_eviction() {
    // QoS 0 deliveries queued before anything was awaited hold the buffers QoS 1 needs.
    let config = Config {
        subs: 2,
        publishes: 0,
        ..device(STATED, 3, 2)
    };
    breaks::<Device>(&config, "SUBACK");
    holds::<Device>(&Config {
        rule: Rule {
            evict_q0: true,
            ..STATED
        },
        ..config
    });
}

#[test]
fn a_receive_maximum_one_lower_serves_one_worker_and_not_two() {
    let rule = Rule {
        evict_q0: true,
        ..STATED
    };
    holds::<Device>(&device(rule, 3, 1));
    holds::<Device>(&device(rule, 4, 2));
    breaks::<Device>(
        &Config {
            workers: 2,
            ..device(rule, 4, 2)
        },
        "PUBACK",
    );
    // A batch holds as many as a pool of that size.
    breaks::<Device>(
        &Config {
            batch: 2,
            ..device(rule, 4, 2)
        },
        "PUBACK",
    );
    // `buffers - 1 - workers * batch` is enough, but the runner sends the receive maximum in the
    // CONNECT, before it knows a worker.
    holds::<Device>(&Config {
        workers: 2,
        ..device(rule, 4, 1)
    });
}

#[test]
fn an_identifier_reserved_for_a_delivery_covers_one_publish_only() {
    let rule = Rule {
        evict_q0: true,
        reserve_id: true,
        ..STATED
    };
    let config = device(rule, 4, 3);
    holds::<Device>(&config);
    breaks::<Device>(
        &Config {
            publishes: 2,
            ..config
        },
        "PUBACK",
    );
}

// The closed rule holds, and each part of it is needed.

#[test]
fn the_crate_shares_the_buffers_so_that_the_rule_holds() {
    for (buffers, workers, subs) in [(3, 2, 1), (3, 2, 2), (4, 2, 2), (4, 3, 1), (5, 3, 1)] {
        holds::<Device>(&Config {
            subs,
            workers,
            publishes: 2,
            drops: 1,
            ..split(buffers)
        });
    }
    // A batch takes its `QoS` 0 deliveries against the same share.
    holds::<Device>(&Config {
        batch: 2,
        publishes: 2,
        drops: 1,
        ..split(4)
    });
    holds::<Device>(&Config {
        workers: 2,
        publishes: 1,
        ..split(8)
    });
}

#[test]
fn one_more_of_either_share_stops() {
    for buffers in [3, 4, 5] {
        let config = split(buffers);
        let handlers = config.rule.handler_q0.expect("the split limits QoS 0");
        let workers = handlers + 1;
        breaks::<Device>(
            &Config {
                workers,
                rule: Rule {
                    handler_q0: Some(handlers + 1),
                    ..config.rule
                },
                ..config
            },
            "PUBACK",
        );
        breaks::<Device>(
            &Config {
                workers,
                rmax: config.rmax + 1,
                ..config
            },
            "PUBACK",
        );
    }
}

#[test]
fn two_buffers_cannot_hold_the_rule() {
    breaks::<Device>(&device(CLOSED, 2, 1), "PUBACK");
}

#[test]
fn the_closed_rule_holds() {
    for (subs, workers, batch) in [(1, 1, 1), (1, 3, 1), (1, 2, 2), (2, 2, 1)] {
        for embassy in [true, false] {
            holds::<Device>(&Config {
                subs,
                workers,
                batch,
                embassy,
                publishes: 2,
                ..device(CLOSED, 3, 1)
            });
        }
    }
    holds::<Device>(&Config {
        workers: 2,
        pids: 2,
        ..device(CLOSED, 4, 2)
    });
}

#[test]
fn each_part_of_the_closed_rule_is_needed() {
    let config = Config {
        workers: 2,
        ..device(CLOSED, 4, 2)
    };
    let without = |rule| Config { rule, ..config };
    breaks::<Device>(
        &without(Rule {
            keep_reading: false,
            ..CLOSED
        }),
        "PUBACK",
    );
    breaks::<Device>(
        &without(Rule {
            drop_q0: false,
            ..CLOSED
        }),
        "PUBACK",
    );
    breaks::<Device>(
        &without(Rule {
            evict_q0: false,
            ..CLOSED
        }),
        "PUBACK",
    );
    breaks::<Device>(
        &without(Rule {
            handler_q0: None,
            ..CLOSED
        }),
        "PUBACK",
    );
    // The receive maximum of today, one below the buffers, leaves no buffer for a held `QoS` 0.
    breaks::<Device>(&Config { rmax: 3, ..config }, "PUBACK");
}

#[test]
fn a_limit_on_every_buffer_of_qos_0_needs_no_eviction() {
    let rule = Rule {
        evict_q0: false,
        handler_q0: None,
        buffer_q0: Some(1),
        ..CLOSED
    };
    holds::<Device>(&Config {
        subs: 2,
        workers: 2,
        ..device(rule, 4, 2)
    });
}

/// A hint that says no while a delivery waits for a place leaves it with no waker, once the place
/// is free.
#[test]
fn a_hint_that_hides_a_blocked_delivery_forgets_it() {
    for embassy in [true, false] {
        let config = Config {
            subs: 2,
            workers: 1,
            embassy,
            publishes: 0,
            ..split(4)
        };
        holds::<Device>(&config);
        breaks::<Device>(
            &Config {
                rule: Rule {
                    hint_hides_blocked: true,
                    ..config.rule
                },
                ..config
            },
            "nobody is told",
        );
    }
}

/// A delivery two subscriptions take needs two buffers while the server counts it once.
#[test]
fn no_receive_maximum_covers_a_delivery_for_two_subscriptions() {
    let config = Config {
        subs: 2,
        fan: true,
        ..device(CLOSED, 3, 1)
    };
    breaks::<Device>(&config, "PUBACK");
}

/// Walked over 3 to 5 buffers, 1 to 3 packet identifiers (1 and 2 with five buffers), and
/// (subscriptions, workers) (1, 1), (1, 3), (2, 1), (2, 2) and (3, 1), each with a batch, the
/// executor and a resumed session in three mixes; not three subscriptions past three buffers, nor
/// a resumed session past four. 97 configurations end in 100 s on a 12-thread x86-64.
///
/// `cargo test --release --manifest-path checks/noalloc/Cargo.toml --lib -- --ignored model`
#[test]
#[ignore = "minutes: the wider walk"]
fn the_closed_rule_holds_over_the_wider_ranges() {
    // Two buffers cannot hold the rule: the reader, one `QoS` 0 and one `QoS` 1 are three.
    for buffers in 3..=5 {
        // Five buffers under three identifiers alone take a third of the walk.
        for pids in 1..=if buffers > 4 { 2 } else { 3 } {
            for (subs, workers, batch) in [(1, 1, 1), (1, 3, 1), (2, 1, 1), (2, 2, 1), (3, 1, 1)] {
                for (embassy, resumed, batch) in
                    [(true, false, batch), (false, false, 2), (true, true, batch)]
                {
                    // With the lost connection these outgrow the walk.
                    if (buffers > 3 && subs > 2) || (buffers > 4 && resumed) {
                        continue;
                    }
                    let config = Config {
                        subs,
                        workers,
                        batch,
                        pids,
                        embassy,
                        resumed,
                        publishes: 2,
                        drops: 1,
                        ..split(buffers)
                    };
                    let walk = holds::<Device>(&config);
                    std::println!(
                        "buffers={buffers} pids={pids} subs={subs} workers={workers} \
                         batch={batch} embassy={embassy} resumed={resumed}: {} states",
                        walk.states
                    );
                }
            }
        }
    }
}
