//! The runner of the heap variant in the [model](crate::model) of a session: a queue per
//! subscription, and a publish the runner sends itself, reading until the server's receive maximum
//! lets it out. It is `runner/` under the rule: the connection is always read, a `QoS` 0 delivery
//! that finds its queue full is dropped, a `QoS` 1 one enters over it, a packet for two
//! subscriptions is acknowledged after both, and an answer that never comes ends the session.

// The cases name first what they change.
#![allow(clippy::inconsistent_struct_constructor)]

use std::vec::Vec;

extern crate std;

use crate::model::{Config, Msg, PUB_ACK, Rule, Runner, SUB_ACK, State, Step, breaks, holds};

/// `COUNTS_COPIES`: the server counts a packet until every part of it is settled.
struct Heap<const COUNTS_COPIES: bool = true>;

fn place(config: &Config, state: &mut State, msg: Msg) {
    let queue = &mut state.queues[usize::from(msg.sub)];
    if msg.q1 || !config.rule.drop_q0 || queue.len() < usize::from(config.buffers) {
        queue.push(Msg { fan: false, ..msg });
    }
}

impl<const COUNTS_COPIES: bool> Runner for Heap<COUNTS_COPIES> {
    const HEAP: bool = true;

    fn may_read(_: &Config, _: &State) -> bool {
        true
    }

    /// A copy is the part of a packet whose other part went to the first subscription. Each
    /// subscription settles in order here (one worker), so the packets still open are at least
    /// the larger of the two counts.
    fn in_flight(state: &State) -> u8 {
        let mut firsts: usize = state.unacked.iter().map(|&sub| usize::from(sub == 0)).sum();
        let mut copies = 0;
        let queued = state.queues.iter().flatten();
        for msg in queued.filter(|msg| msg.q1) {
            firsts += usize::from(msg.sub == 0);
            copies += usize::from(!msg.owner);
        }
        for handler in &state.handlers {
            for &(_, owner, _) in handler.held.iter().filter(|(q1, ..)| *q1) {
                firsts += usize::from(handler.sub == 0);
                copies += usize::from(!owner);
            }
        }
        let uncounted = if COUNTS_COPIES {
            copies.saturating_sub(firsts)
        } else {
            0
        };
        state.in_flight() + u8::try_from(uncounted).unwrap_or(u8::MAX)
    }

    fn read(config: &Config, state: &mut State, msg: Msg) {
        if !state.joined(msg.sub) {
            if msg.q1 {
                state.held.push(msg);
            }
            return;
        }
        if msg.fan && state.joined(1) {
            let copy = Msg {
                owner: false,
                ..state.copy_for(msg, 1)
            };
            place(config, state, copy);
        }
        place(config, state, msg);
    }

    fn settle(_: &Config, _: &mut State) {}

    /// No further step. A queue holds its places and what the receive maximum lets past them.
    fn steps(
        config: &Config,
        state: &State,
        _: &mut Vec<(Step, State)>,
    ) -> Result<(), &'static str> {
        let bound = usize::from(config.buffers) + usize::from(config.rmax);
        if state.queues.iter().any(|queue| queue.len() > bound) {
            return Err("a queue holds more than its places and the receive maximum");
        }
        Ok(())
    }
}

const STATED: Rule = Rule {
    drop_q0: true,
    evict_q0: false,
    evict_whole: false,
    yields: false,
    handler_q0: None,
    after_last: false,
    release_at_join: true,
    hint_hides_blocked: false,
};

/// One place in a queue, and a receive maximum of two.
const BASE: Config = Config {
    buffers: 1,
    wire: 1,
    rule: STATED,
    ..Config::PLAIN
};

#[test]
fn the_rule_holds_and_a_queue_is_bounded() {
    for (subs, workers, embassy) in [(1, 1, true), (1, 2, true), (2, 1, false)] {
        for rmax in 1..=2 {
            holds::<Heap>(&Config {
                subs,
                workers,
                embassy,
                rmax,
                ..BASE
            });
        }
    }
}

/// Without the drop the `QoS` 0 deliveries, which the server sends without limit, pile up.
#[test]
fn dropping_qos_0_at_a_full_queue_is_needed() {
    breaks::<Heap>(
        &Config {
            rule: Rule {
                drop_q0: false,
                ..STATED
            },
            ..BASE
        },
        "more than",
    );
}

/// A server that counted a packet as soon as its first part is settled would go on sending, and
/// the slower subscription's copies would have no bound.
#[test]
fn a_packet_counted_until_its_last_part_bounds_the_copies() {
    let config = Config {
        subs: 2,
        fan: true,
        embassy: false,
        ..BASE
    };
    holds::<Heap>(&config);
    breaks::<Heap<false>>(&config, "more than");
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
/// maximum 2 with two identifiers.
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
                            ..Config::PLAIN
                        });
                    }
                }
            }
        }
    }
}

fn walk_one(config: Config) {
    let walk = holds::<Heap>(&config);
    std::println!("{config:?}: {} states", walk.states);
}
