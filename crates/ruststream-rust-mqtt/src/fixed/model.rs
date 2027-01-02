//! The runner of the device variant in the [model](crate::model) of a session: one pool of
//! receive buffers for the reader, the queues, the handlers and the held deliveries. It is
//! `runner.rs` under the rule: the connection is always read, a `QoS` 0 delivery that finds no
//! free buffer is dropped, a `QoS` 1 one takes the buffer of a queued `QoS` 0 one, the handlers
//! with only a settlement left run before either, and a packet for several subscriptions is one
//! buffer, acknowledged after its last part.
//!
//! The walk counts the buffers from what is queued and held, so a part that ends without giving
//! its buffer back is beyond what it can see.

use std::vec::Vec;

extern crate std;

use crate::fixed::state::shares;
use crate::model::{Config, Msg, Rule, Runner, State, Step, breaks, holds, packets};

struct Device;

/// Whether the pool has a buffer for one more delivery. One is always the reader's.
fn room(config: &Config, state: &State) -> bool {
    let queued = state.queues.iter().flatten().chain(&state.held);
    let handled = state.handlers.iter().flat_map(|h| &h.held);
    let parts = queued
        .map(|msg| msg.packet)
        .chain(handled.map(|held| held.2));
    packets(parts) < usize::from(config.buffers) - 1
}

/// Whether the head of `sub`'s queue may go to a handler now.
fn handable(config: &Config, state: &State, sub: usize) -> bool {
    let q0_held = state
        .handlers
        .iter()
        .flat_map(|h| &h.held)
        .filter(|(q1, ..)| !q1)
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
fn push(config: &Config, state: &mut State, msg: Msg) {
    let at = usize::from(msg.sub);
    state.queues[at].push(msg);
    // A handler that runs polls its stream again by itself once it ends.
    let busy = state.handlers.iter().filter(|h| h.sub == msg.sub).count();
    let served = !config.embassy || state.opened == config.subs;
    if config.rule.hint_hides_blocked
        && served
        && busy < usize::from(config.workers)
        && !handable(config, state, at)
    {
        state.asleep |= 1 << msg.sub;
    }
}

/// Routes a delivery that has its buffer, every part of it at once.
fn route(config: &Config, state: &mut State, mut msg: Msg) {
    // A persistent session's server sends before the subscription is in the table.
    if !state.joined(msg.sub) {
        if msg.q1 {
            state.held.push(Msg { fan: false, ..msg });
        }
        return;
    }
    let others: Vec<u8> = (1..config.subs)
        .filter(|&sub| msg.fan && state.joined(sub))
        .collect();
    msg.fan = false;
    if !others.is_empty() {
        msg.packet = state.new_packet();
    }
    push(config, state, msg);
    for sub in others {
        let mut part = state.copy_for(msg, sub);
        part.owner = config.rule.after_last;
        push(config, state, part);
    }
}

/// The queued `QoS` 0 deliveries that may give their buffer up to a `QoS` 1 one, each with
/// every read of it taken out of the queues.
fn evictions(config: &Config, state: &State) -> Vec<(Msg, State)> {
    let mut found = Vec::new();
    for (sub, queue) in state.queues.iter().enumerate() {
        for (at, &msg) in queue.iter().enumerate().filter(|(_, msg)| !msg.q1) {
            let read_by_a_handler = msg.packet != 0
                && state
                    .handlers
                    .iter()
                    .any(|h| h.held.iter().any(|held| held.2 == msg.packet));
            if config.rule.evict_whole && read_by_a_handler {
                continue;
            }
            let mut next = state.clone();
            if msg.packet == 0 {
                next.queues[sub].remove(at);
            } else {
                for queue in &mut next.queues {
                    queue.retain(|other| other.packet != msg.packet);
                }
            }
            found.push((msg, next));
        }
    }
    found
}

impl Runner for Device {
    const HEAP: bool = false;

    fn may_read(_: &Config, state: &State) -> bool {
        state.rx.is_none()
    }

    /// A shared packet counts once, until its last part is settled.
    fn in_flight(state: &State) -> u8 {
        state.in_flight()
    }

    fn read(_: &Config, state: &mut State, msg: Msg) {
        state.rx = Some(msg);
    }

    fn settle(config: &Config, state: &mut State) {
        if let Some(msg) = state.rx
            && (room(config, state) || (!msg.q1 && !state.joined(msg.sub)))
        {
            state.rx = None;
            route(config, state, msg);
        }
    }

    /// What the runner does with a delivery that found no free buffer.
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
        let Some(msg) = state.rx else { return Ok(()) };
        let settling = state.handlers.iter().any(|h| h.quick);
        if settling && config.rule.yields {
            return Ok(());
        }
        let dropped: Vec<(Msg, State)> = if msg.q1 {
            let evicted = if config.rule.evict_q0 {
                evictions(config, state)
            } else {
                Vec::new()
            };
            // The crate takes the first it finds, so each has to free a buffer. Without one it
            // ends the session: the server seems to have sent too much.
            if evicted.is_empty() || evicted.iter().any(|(_, next)| !room(config, next)) {
                return Err("a QoS 1 delivery finds no buffer");
            }
            evicted
        } else if config.rule.drop_q0 {
            let mut next = state.clone();
            next.rx = None;
            std::vec![(msg, next)]
        } else {
            Vec::new()
        };
        if settling && !dropped.is_empty() {
            return Err("a delivery was dropped before a handler that had only to settle ran");
        }
        out.extend(
            dropped
                .into_iter()
                .map(|(gone, next)| (Step::Drop(gone), next)),
        );
        Ok(())
    }
}

const RULE: Rule = Rule {
    drop_q0: true,
    evict_q0: true,
    evict_whole: true,
    yields: true,
    handler_q0: None,
    after_last: true,
    release_at_join: true,
    hint_hides_blocked: false,
};

/// The rule over `buffers`, shared out as the crate shares them.
fn split(buffers: u8) -> Config {
    let shares = shares(usize::from(buffers));
    let narrow = |share| u8::try_from(share).expect("a model's pool fits a u8");
    Config {
        buffers,
        rmax: narrow(shares.server),
        rule: Rule {
            handler_q0: Some(narrow(shares.handlers_qos0)),
            ..RULE
        },
        ..Config::PLAIN
    }
}

#[test]
fn the_rule_holds() {
    for (buffers, workers, subs, batch) in [
        (3, 2, 1, 1),
        (3, 2, 2, 1),
        (4, 2, 2, 1),
        (4, 3, 1, 1),
        (4, 2, 1, 2),
        (5, 3, 1, 1),
    ] {
        for embassy in [true, false] {
            holds::<Device>(&Config {
                subs,
                workers,
                batch,
                embassy,
                publishes: 1,
                drops: 1,
                abandons: 1,
                ..split(buffers)
            });
        }
    }
}

/// A packet for two or three subscriptions takes one buffer and one place of the receive maximum,
/// whatever the end of its parts.
#[test]
fn a_shared_packet_is_one_buffer_until_its_last_part() {
    for (buffers, subs) in [(3, 2), (3, 3)] {
        holds::<Device>(&Config {
            subs,
            workers: 1,
            fan: true,
            embassy: false,
            drops: 1,
            abandons: 1,
            publishes: 0,
            ..split(buffers)
        });
    }
}

/// The rule without one of its parts, and what that breaks.
#[test]
fn each_part_of_the_rule_is_needed() {
    let config = Config {
        workers: 2,
        ..split(4)
    };
    let rule = config.rule;
    let shared = Config {
        subs: 2,
        workers: 1,
        fan: true,
        embassy: false,
        publishes: 0,
        ..split(3)
    };
    let without = |config: Config, rule, why| {
        holds::<Device>(&config);
        breaks::<Device>(&Config { rule, ..config }, why);
    };
    without(
        config,
        Rule {
            drop_q0: false,
            ..rule
        },
        "PUBACK",
    );
    without(
        config,
        Rule {
            evict_q0: false,
            ..rule
        },
        "no buffer",
    );
    without(
        config,
        Rule {
            handler_q0: None,
            ..rule
        },
        "no buffer",
    );
    without(
        config,
        Rule {
            yields: false,
            ..rule
        },
        "had only to settle",
    );
    let rule = shared.rule;
    without(
        Config {
            publishes: 1,
            ..shared
        },
        Rule {
            evict_whole: false,
            ..rule
        },
        "no buffer",
    );
    without(
        shared,
        Rule {
            after_last: false,
            ..rule
        },
        "no buffer",
    );
}

#[test]
fn one_more_of_either_share_leaves_a_delivery_without_a_buffer() {
    for buffers in [3, 4, 5] {
        let config = split(buffers);
        let handlers = config.rule.handler_q0.expect("the split limits QoS 0");
        let config = Config {
            workers: handlers + 1,
            ..config
        };
        breaks::<Device>(
            &Config {
                rule: Rule {
                    handler_q0: Some(handlers + 1),
                    ..config.rule
                },
                ..config
            },
            "no buffer",
        );
        breaks::<Device>(
            &Config {
                rmax: config.rmax + 1,
                ..config
            },
            "no buffer",
        );
    }
}

/// Held deliveries go to their queue in the step that puts the route into the table, so on a
/// session resumed after a lost connection no newer one passes them.
#[test]
fn a_resumed_session_keeps_the_order_of_held_deliveries() {
    let config = Config {
        resumed: true,
        publishes: 0,
        ..split(3)
    };
    let as_at_the_suback = Rule {
        release_at_join: false,
        ..config.rule
    };
    for config in [
        config,
        // The same order comes of a connection lost under a session that started clean.
        Config {
            resumed: false,
            drops: 1,
            ..config
        },
    ] {
        holds::<Device>(&config);
        breaks::<Device>(
            &Config {
                rule: as_at_the_suback,
                ..config
            },
            "overtook",
        );
    }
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

/// Walked over 3 to 5 buffers, one and two packet identifiers, and (subscriptions, workers)
/// (1, 1), (1, 3), (2, 1), (2, 2) and (3, 1), each with a batch, the executor and a resumed
/// session in three mixes; not three subscriptions past three buffers, nor a resumed session
/// past four, nor two subscriptions with two workers and a batch over five. Packets for several subscriptions with one worker over 3 and 4 buffers.
///
/// `cargo test --release --manifest-path checks/noalloc/Cargo.toml --lib -- --ignored fixed::model`
#[test]
#[ignore = "minutes: the wider walk"]
fn the_rule_holds_over_the_wider_ranges() {
    for buffers in 3..=5 {
        for pids in 1..=2 {
            for (subs, workers, batch) in [(1, 1, 1), (1, 3, 1), (2, 1, 1), (2, 2, 1), (3, 1, 1)] {
                for (embassy, resumed, batch) in
                    [(true, false, batch), (false, false, 2), (true, true, batch)]
                {
                    // With the lost connection these outgrow the walk.
                    let two_batches = (subs, workers, batch) == (2, 2, 2);
                    if (buffers > 3 && subs > 2) || (buffers > 4 && (resumed || two_batches)) {
                        continue;
                    }
                    walk_one(Config {
                        subs,
                        workers,
                        batch,
                        pids,
                        embassy,
                        resumed,
                        publishes: 2,
                        drops: 1,
                        abandons: 1,
                        ..split(buffers)
                    });
                }
            }
        }
        for subs in 2..=3 {
            if buffers > 4 || (buffers > 3 && subs > 2) {
                continue;
            }
            walk_one(Config {
                subs,
                fan: true,
                embassy: false,
                drops: 1,
                abandons: 1,
                ..split(buffers)
            });
        }
    }
}

fn walk_one(config: Config) {
    let walk = holds::<Device>(&config);
    std::println!("{config:?}: {} states", walk.states);
}
