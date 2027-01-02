//! The runner of the heap variant in the [model](crate::model) of a session: a bounded queue per
//! subscription, deliveries set aside while their queue is full, and a publish the runner sends
//! itself, reading until the server's receive maximum lets it out. It is `runner/` under the
//! rule: while an answer is awaited the runner reads, sets `QoS` 1 aside and drops `QoS` 0, and
//! an answer that never comes ends the session.

// The cases name first what they change.
#![allow(clippy::inconsistent_struct_constructor)]

use std::vec::Vec;

extern crate std;

use crate::model::{Config, Msg, PUB_ACK, Rule, Runner, SUB_ACK, State, Step, breaks, holds};

/// `AFTER_COPIES`: a `QoS` 1 delivery whose copies were set aside waits for them, so the server
/// keeps counting it until the copies have their places.
struct Heap<const AFTER_COPIES: bool = true>;

fn place(config: &Config, state: &mut State, msg: Msg, awaited: bool) {
    let queue = &state.queues[usize::from(msg.sub)];
    let behind = config.rule.park_behind && state.parked.iter().any(|m| m.sub == msg.sub);
    if queue.len() < usize::from(config.buffers) && !behind {
        state.queues[usize::from(msg.sub)].push(Msg { fan: false, ..msg });
    } else if msg.q1 || !(config.rule.drop_q0 && awaited) {
        state.parked.push(Msg { fan: false, ..msg });
    }
}

impl<const AFTER_COPIES: bool> Runner for Heap<AFTER_COPIES> {
    const HEAP: bool = true;

    fn may_read(config: &Config, state: &State) -> bool {
        let awaited = state.awaited::<Self>(config) != 0;
        // A publish the server's receive maximum holds back reads by itself.
        state.parked.is_empty()
            || state.handlers.iter().any(|h| h.blocked)
            || (config.rule.keep_reading && awaited)
    }

    fn read(config: &Config, state: &mut State, msg: Msg) {
        let awaited = state.awaited::<Self>(config) != 0;
        if !state.joined(msg.sub) {
            if msg.q1 {
                state.held.push(msg);
            }
            return;
        }
        // The copies first: they settle nothing.
        let before = state.parked.len();
        if msg.fan && state.joined(1) {
            let copy = state.copy_for_second(msg);
            place(config, state, copy, awaited);
        }
        if AFTER_COPIES && msg.q1 && state.parked.len() > before {
            // Only the first subscription fans out, so `fan` marks a delivery that waits.
            state.parked.push(Msg { fan: true, ..msg });
        } else {
            place(config, state, msg, awaited);
        }
    }

    fn settle(_: &Config, _: &mut State) {}

    /// Every set-aside delivery moves once its queue has room, unless an older one of its
    /// subscription or a copy of its own packet is still aside. The runner gets to it in its own
    /// time: a handler takes from a queue while the runner may be in the middle of a read.
    fn steps(
        config: &Config,
        state: &State,
        out: &mut Vec<(Step, State)>,
    ) -> Result<(), &'static str> {
        let mut next = state.clone();
        let mut at = 0;
        while at < next.parked.len() {
            let msg = next.parked[at];
            let ahead = &next.parked[..at];
            let waits = ahead.iter().any(|m| m.sub == msg.sub)
                || (msg.fan && ahead.iter().any(|m| !m.owner));
            if waits || next.queues[usize::from(msg.sub)].len() >= usize::from(config.buffers) {
                at += 1;
            } else {
                next.parked.remove(at);
                next.queues[usize::from(msg.sub)].push(Msg { fan: false, ..msg });
            }
        }
        if next.parked.len() < state.parked.len() {
            out.push((Step::Unpark, next));
        }
        Ok(())
    }
}

const STATED: Rule = Rule {
    keep_reading: true,
    drop_q0: true,
    evict_q0: false,
    park_behind: true,
    handler_q0: None,
    buffer_q0: None,
    reserve_id: false,
    release_at_join: true,
    hint_hides_blocked: false,
};

/// One place in a queue, and a receive maximum of two.
const BASE: Config = Config {
    buffers: 1,
    wire: 1,
    ..Config::TODAY
};

#[test]
fn the_rule_holds_and_sets_aside_the_receive_maximum_and_one() {
    for (subs, workers, embassy) in [(1, 1, true), (1, 2, true), (2, 1, false)] {
        for rmax in 1..=2 {
            let config = Config {
                subs,
                workers,
                embassy,
                rmax,
                // One `QoS` 0 delivery may have been set aside before anything was awaited.
                parked_bound: rmax + 1,
                rule: STATED,
                ..BASE
            };
            holds::<Heap>(&config);
        }
    }
}

#[test]
fn each_part_of_the_rule_is_needed() {
    let config = Config {
        subs: 2,
        workers: 2,
        parked_bound: 3,
        rule: STATED,
        ..BASE
    };
    let without = |rule| Config { rule, ..config };
    breaks::<Heap>(
        &without(Rule {
            keep_reading: false,
            ..STATED
        }),
        "SUBACK",
    );
    breaks::<Heap>(
        &without(Rule {
            drop_q0: false,
            ..STATED
        }),
        "set aside",
    );
    breaks::<Heap>(
        &without(Rule {
            park_behind: false,
            ..STATED
        }),
        "overtook",
    );
}

/// A copy settles nothing, so only the delivery that owns the acknowledgement, kept back until
/// its copies have their places, makes the server's receive maximum bound them.
#[test]
fn copies_for_a_second_subscription_are_bounded_by_the_receive_maximum() {
    let config = Config {
        subs: 2,
        fan: true,
        embassy: false,
        rmax: 2,
        // The bound of one subscription, once per subscription the packet reaches.
        parked_bound: 6,
        rule: STATED,
        ..BASE
    };
    holds::<Heap>(&config);
    breaks::<Heap<false>>(&config, "set aside");
}

/// A server whose queue to the client is full drops an answer. Nothing but the deadline ends
/// the wait for it.
#[test]
fn a_lost_answer_ends_the_session_by_the_deadline() {
    // The SUBACK of the only subscription; a PUBACK that holds the packet identifier a second
    // publish needs.
    for (lost, publishes, name) in [(SUB_ACK, 0, "SUBACK"), (PUB_ACK, 2, "PUBACK")] {
        let config = Config {
            lost,
            publishes,
            parked_bound: 3,
            rule: STATED,
            ..BASE
        };
        breaks::<Heap>(&config, name);
        holds::<Heap>(&Config {
            deadline: true,
            ..config
        });
    }
}

/// Held deliveries go to their queue in the step that puts the route into the table, so on a
/// session resumed after a lost connection no newer one passes them. Released any later, at the
/// SUBSCRIBE, one read in between does.
#[test]
fn a_resumed_session_keeps_the_order_of_held_deliveries() {
    for (subs, workers) in [(1, 1), (1, 2), (2, 1)] {
        let config = Config {
            subs,
            workers,
            drops: 1,
            parked_bound: 3,
            rule: STATED,
            ..BASE
        };
        holds::<Heap>(&config);
        breaks::<Heap>(
            &Config {
                rule: Rule {
                    release_at_join: false,
                    ..STATED
                },
                ..config
            },
            "overtook",
        );
    }
}

/// Walked with one or two places per queue, receive maximum 1 and 2, one and two packet
/// identifiers, over (subscriptions, workers) (1, 1), (1, 3), (2, 1) and (2, 2), the last at one
/// place and receive maximum 1 only; the fanning packet at (2, 1), one place, and not at receive
/// maximum 2 with two identifiers. 55 configurations end in 161 s under 3 GB on a 12-thread
/// x86-64.
///
/// `cargo test --release --all-features --lib -- --ignored heap::model`
#[test]
#[ignore = "minutes: the wider walk"]
fn the_rule_holds_over_the_wider_ranges() {
    let both = [(true, false), (false, false)];
    // Copies multiply the states: they are walked with one worker and one place per queue.
    let fanning = [(false, true)];
    for queue in 1..=2 {
        for rmax in 1..=2 {
            for pids in 1..=2 {
                for (subs, workers) in [(1, 1), (1, 3), (2, 1), (2, 2)] {
                    // Two subscriptions with two workers outgrow the limit at the larger sizes.
                    if (subs, workers) == (2, 2) && (rmax, queue) != (1, 1) {
                        continue;
                    }
                    let fans = (queue, subs, workers) == (1, 2, 1) && (pids, rmax) != (2, 2);
                    let fanned = &fanning[..usize::from(fans)];
                    for &(embassy, fan) in both.iter().chain(fanned) {
                        walk_one(Config {
                            subs,
                            workers,
                            pids,
                            rmax,
                            embassy,
                            fan,
                            buffers: queue,
                            publishes: 2,
                            lost: SUB_ACK | PUB_ACK,
                            deadline: true,
                            rule: STATED,
                            ..Config::TODAY
                        });
                    }
                }
            }
        }
    }
}

fn walk_one(config: Config) {
    // The receive maximum and one, once per subscription a packet reaches.
    let targets = if config.fan { 2 } else { 1 };
    let config = Config {
        parked_bound: targets * (config.rmax + 1),
        ..config
    };
    let walk = holds::<Heap>(&config);
    std::println!("{config:?}: {} states, {} aside", walk.states, walk.parked);
}
