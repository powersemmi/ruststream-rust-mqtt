//! The runner of the heap variant in the [model](crate::model) of a session: a bounded queue per
//! subscription, deliveries set aside while their queue is full, and a publish the runner sends
//! itself, reading until the server's receive maximum lets it out.
//!
//! With every rule off it is `runner.rs` as it is today.

// The cases name first what they change.
#![allow(clippy::inconsistent_struct_constructor)]

use std::vec::Vec;

extern crate std;

use crate::model::{Config, Msg, Rule, Runner, State, Step, breaks, holds};

struct Heap;

fn place(config: &Config, state: &mut State, msg: Msg, awaited: bool) {
    let queue = &state.queues[usize::from(msg.sub)];
    let behind = config.rule.park_behind && state.parked.iter().any(|m| m.sub == msg.sub);
    if queue.len() < usize::from(config.buffers) && !behind {
        state.queues[usize::from(msg.sub)].push(msg);
    } else if msg.q1 || !(config.rule.drop_q0 && awaited) {
        state.parked.push(msg);
    }
}

impl Runner for Heap {
    const HEAP: bool = true;

    fn may_read(config: &Config, state: &State) -> bool {
        let awaited = state.awaited::<Self>(config) != 0;
        // A publish the server's receive maximum holds back reads by itself, today too.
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
        if msg.fan && state.joined(1) {
            let copy = state.copy_for_second(msg);
            place(config, state, copy, awaited);
        }
        place(config, state, Msg { fan: false, ..msg }, awaited);
    }

    fn settle(config: &Config, state: &mut State) {
        // The runner moves nothing while it is inside a publish.
        if state.handlers.iter().any(|h| h.blocked) {
            return;
        }
        while let Some(&msg) = state.parked.first()
            && state.queues[usize::from(msg.sub)].len() < usize::from(config.buffers)
        {
            state.parked.remove(0);
            state.queues[usize::from(msg.sub)].push(msg);
        }
    }

    fn steps(_: &Config, _: &State, _: &mut Vec<(Step, State)>) -> Result<(), &'static str> {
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
    release_at_join: false,
};

/// One place in a queue, and a receive maximum of two.
const BASE: Config = Config {
    buffers: 1,
    wire: 1,
    ..Config::TODAY
};

#[test]
fn today_a_start_stalls_on_a_full_queue() {
    breaks::<Heap>(
        &Config {
            subs: 2,
            publishes: 0,
            ..BASE
        },
        "SUBACK",
    );
}

/// The runner reads inside its publish, so nothing stalls; what it sets aside has no bound.
#[test]
fn today_a_publish_held_back_sets_aside_without_bound() {
    breaks::<Heap>(
        &Config {
            parked_bound: 6,
            wire: 2,
            ..BASE
        },
        "set aside",
    );
}

/// The same read pushes a new delivery past the ones set aside, once another worker made room.
#[test]
fn today_a_publish_held_back_reorders_a_subscription() {
    breaks::<Heap>(&Config { workers: 2, ..BASE }, "overtook");
}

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

/// A copy settles nothing, so the server's receive maximum does not count it.
#[test]
fn copies_for_a_second_subscription_have_no_bound() {
    breaks::<Heap>(
        &Config {
            subs: 2,
            fan: true,
            embassy: false,
            parked_bound: 6,
            rule: STATED,
            ..BASE
        },
        "set aside",
    );
}

/// `cargo test --release --all-features --lib -- --ignored heap::model`
#[test]
#[ignore = "minutes: the wider walk"]
fn the_rule_holds_over_the_wider_ranges() {
    for queue in 1..=3 {
        for rmax in 1..=3 {
            for pids in 1..=3 {
                for (subs, workers) in [(1, 1), (1, 3), (2, 1), (2, 2), (3, 1)] {
                    for embassy in [true, false] {
                        let walk = holds::<Heap>(&Config {
                            subs,
                            workers,
                            pids,
                            rmax,
                            embassy,
                            buffers: queue,
                            publishes: 2,
                            parked_bound: rmax + 1,
                            rule: STATED,
                            ..Config::TODAY
                        });
                        std::println!(
                            "queue={queue} rmax={rmax} pids={pids} subs={subs} \
                             workers={workers} embassy={embassy}: {} states, {} aside",
                            walk.states,
                            walk.parked
                        );
                    }
                }
            }
        }
    }
}
