//! A model of one session, walked over every order of its steps: the server, the handlers and the
//! openings of subscriptions are shared, and each variant's runner is a [`Runner`] beside the code
//! it describes (`fixed/model.rs`, `heap/model.rs`).
//!
//! The question it answers: from every reachable state in which somebody waits for an answer of the
//! server (a SUBACK, or a PUBACK once the packet identifiers are out), can that answer still be
//! read, or can the session still end? The server is never counted on to send anything more, and
//! it may drop an answer ([`Config::lost`]): then only the runner's deadline ([`Config::deadline`])
//! ends the wait, and everyone who waited is answered. It also checks that no `QoS` 1
//! delivery is dropped, that a subscription's deliveries reach its handlers in order, and how many
//! deliveries are set aside.
//!
//! Left out: a write that blocks, the command channel and the send buffers (the runner always
//! drains them), `QoS` 2 (a PUBREC and a PUBCOMP stand in the same place as a PUBACK), keyed
//! workers, the deferred retry (its copy holds no receive buffer), a connect again without a
//! reboot (the broker's memory is taken once).

// Each build compiles one variant's runner, so part of the shared world goes unused in either, and
// a step's fields are read only when an order is printed.
#![allow(dead_code, clippy::struct_excessive_bools, clippy::nonminimal_bool)]
#![allow(clippy::too_many_lines)]

extern crate std;

use std::collections::HashMap;
use std::format;
use std::string::String;
use std::vec;
use std::vec::Vec;

/// One delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Msg {
    pub(crate) sub: u8,
    pub(crate) q1: bool,
    /// The order within the subscription, renumbered after every step.
    pub(crate) seq: u8,
    /// Whether this one owns the acknowledgement (a copy settles nothing).
    pub(crate) owner: bool,
    /// Whether the packet reaches the second subscription as well.
    pub(crate) fan: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Packet {
    Publish(Msg),
    PubAck,
    SubAck,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Handler {
    pub(crate) sub: u8,
    /// `true` for each `QoS` 1 delivery the handler holds, and whether it owns the ack.
    pub(crate) held: Vec<(bool, bool)>,
    /// Publishes still to make before it settles.
    left: u8,
    /// Its publish is the one the heap runner is sending.
    pub(crate) blocked: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub(crate) struct State {
    pub(crate) wire: Vec<Packet>,
    pub(crate) queues: Vec<Vec<Msg>>,
    pub(crate) handlers: Vec<Handler>,
    /// Deliveries no subscription takes yet.
    pub(crate) held: Vec<Msg>,
    /// Subscriptions whose SUBACK was read.
    pub(crate) opened: u8,
    /// The one being opened: 0 not begun, 1 in the table, 2 SUBSCRIBE sent.
    pub(crate) step: u8,
    /// Packet identifiers waiting for the server.
    pub(crate) ids: u8,
    /// Device variant: the publish in the reader's own buffer.
    pub(crate) rx: Option<Msg>,
    /// Device variant, as it is today: the reader holds one of the buffers.
    pub(crate) has: bool,
    /// Device variant: a packet being copied for a second subscription.
    pub(crate) copying: Option<Msg>,
    /// Heap variant: deliveries set aside.
    pub(crate) parked: Vec<Msg>,
    /// Heap variant: the subscription of each acknowledgement queued behind a publish the runner
    /// is still sending.
    unacked: Vec<u8>,
    /// Acknowledgements the server counts again by subscription: the ones it resends after a
    /// lost connection, before anything new.
    redeliver: Vec<u8>,
    /// Device variant: the subscriptions, a bit each, whose stream was not polled after the wake
    /// that queued a delivery: nothing wakes them again.
    pub(crate) asleep: u8,
    /// How many times the connection was lost.
    losses: u8,
    /// The session is over: nothing happens after it.
    ended: bool,
}

/// The changes to today's code under test; all off is today's code.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Rule {
    /// While an answer is awaited the runner keeps reading (the device variant then also keeps
    /// the reader's buffer out of every queue).
    pub(crate) keep_reading: bool,
    /// A `QoS` 0 delivery that does not fit is dropped while an answer is awaited.
    pub(crate) drop_q0: bool,
    /// A queued `QoS` 0 delivery is dropped to make room for a `QoS` 1 one.
    pub(crate) evict_q0: bool,
    /// A delivery goes behind the ones of its subscription already set aside.
    pub(crate) park_behind: bool,
    /// How many `QoS` 0 deliveries the handlers may hold at once.
    pub(crate) handler_q0: Option<u8>,
    /// How many buffers `QoS` 0 deliveries may take at all, queued or held.
    pub(crate) buffer_q0: Option<u8>,
    /// A delivery is handed out only once a packet identifier is reserved for its first publish.
    pub(crate) reserve_id: bool,
    /// Held deliveries reach a subscription as it joins the table, not at its SUBACK.
    pub(crate) release_at_join: bool,
    /// Device variant: a stream says it is not ready while its oldest delivery waits for a place.
    /// The core does not poll it then, and the waker the delivery spent is not stored again.
    pub(crate) hint_hides_blocked: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Config {
    pub(crate) subs: u8,
    pub(crate) workers: u8,
    pub(crate) batch: u8,
    pub(crate) pids: u8,
    /// The receive maximum: `QoS` 1 deliveries the server has in flight.
    pub(crate) rmax: u8,
    /// Device: the receive buffers. Heap: the places in one subscription's queue.
    pub(crate) buffers: u8,
    /// Publishes on the way to the client at once.
    pub(crate) wire: u8,
    /// The most publishes a handler makes before it settles.
    pub(crate) publishes: u8,
    /// Embassy: no handler runs until every subscription is open.
    pub(crate) embassy: bool,
    /// A persistent session: the server sends before the SUBSCRIBE.
    pub(crate) resumed: bool,
    /// The first subscription's packets reach the second one too.
    pub(crate) fan: bool,
    /// How many deliveries may be set aside before the walk calls it unbounded.
    pub(crate) parked_bound: u8,
    /// The answers the server may drop: [`SUB_ACK`], [`PUB_ACK`].
    pub(crate) lost: u8,
    /// An awaited answer may be overdue, which ends the session.
    pub(crate) deadline: bool,
    /// How many times the connection may be lost, at any point.
    pub(crate) drops: u8,
    pub(crate) rule: Rule,
}

impl Config {
    pub(crate) const TODAY: Self = Self {
        subs: 1,
        workers: 1,
        batch: 1,
        pids: 1,
        rmax: 2,
        buffers: 3,
        wire: 2,
        publishes: 1,
        embassy: true,
        resumed: false,
        fan: false,
        parked_bound: 8,
        lost: 0,
        deadline: false,
        drops: 0,
        rule: Rule {
            keep_reading: false,
            drop_q0: false,
            evict_q0: false,
            park_behind: false,
            handler_q0: None,
            buffer_q0: None,
            reserve_id: false,
            release_at_join: false,
            hint_hides_blocked: false,
        },
    };
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Step {
    ServerSends(Msg),
    ReadPublish(Msg),
    ReadPubAck,
    ReadSubAck,
    Join,
    Subscribe,
    Take {
        sub: u8,
        publishes: u8,
    },
    Publish {
        sub: u8,
    },
    Settle {
        sub: u8,
    },
    Copy,
    Drop(Msg),
    /// Heap variant: the runner moves what it had set aside and now has room for.
    Unpark,
    /// The server's queue to the client was full: an answer never comes.
    LoseAnswer,
    /// The awaited answer is overdue: the session ends.
    GiveUp,
    /// The connection is lost, and the next session resumes what the server kept.
    Lose,
}

/// What a variant's runner does with the connection.
pub(crate) trait Runner {
    const HEAP: bool;

    fn may_read(config: &Config, state: &State) -> bool;

    /// A PUBLISH came off the wire.
    fn read(config: &Config, state: &mut State, msg: Msg);

    /// What the runner does at once, without a choice to make.
    fn settle(config: &Config, state: &mut State);

    /// Its own further steps; `Err` names what a step broke.
    fn steps(
        config: &Config,
        state: &State,
        out: &mut Vec<(Step, State)>,
    ) -> Result<(), &'static str>;
}

pub(crate) const SUB_ACK: u8 = 1;
pub(crate) const PUB_ACK: u8 = 2;

impl State {
    fn new(config: &Config) -> Self {
        Self {
            queues: vec![Vec::new(); usize::from(config.subs)],
            redeliver: vec![0; usize::from(config.subs)],
            ..Self::default()
        }
    }

    /// Whether the subscription is in the table.
    pub(crate) fn joined(&self, sub: u8) -> bool {
        sub < self.opened || (sub == self.opened && self.step > 0)
    }

    fn asked(&self, sub: u8) -> bool {
        sub < self.opened || (sub == self.opened && self.step == 2)
    }

    /// The identifiers nobody holds.
    fn free_ids(&self, config: &Config) -> u8 {
        let reserved = if config.rule.reserve_id {
            self.handlers.iter().filter(|h| h.left > 0).count()
        } else {
            0
        };
        config
            .pids
            .saturating_sub(self.ids)
            .saturating_sub(u8::try_from(reserved).unwrap_or(u8::MAX))
    }

    /// Whether somebody waits for an answer only the wire can bring.
    pub(crate) fn awaited<R: Runner>(&self, config: &Config) -> u8 {
        let mut awaited = 0;
        if self.ended {
            return awaited;
        }
        if self.step == 2 {
            awaited |= SUB_ACK;
        }
        let publisher_waits = if R::HEAP {
            self.handlers.iter().any(|h| h.blocked)
        } else {
            (self.ids >= config.pids && self.handlers.iter().any(|h| h.left > 0))
                || (self.step == 1 && self.ids >= config.pids)
        };
        if publisher_waits {
            awaited |= PUB_ACK;
        }
        awaited
    }

    /// The `QoS` 1 deliveries the server still counts against its receive maximum.
    fn in_flight(&self) -> u8 {
        let msgs = self
            .wire
            .iter()
            .filter_map(|packet| match packet {
                Packet::Publish(msg) => Some(msg),
                _ => None,
            })
            .chain(self.queues.iter().flatten())
            .chain(&self.held)
            .chain(&self.rx)
            .chain(&self.copying)
            .chain(&self.parked)
            .filter(|msg| msg.q1 && msg.owner)
            .count();
        let handled = self
            .handlers
            .iter()
            .flat_map(|h| &h.held)
            .filter(|(q1, owner)| *q1 && *owner)
            .count();
        u8::try_from(msgs + handled + self.unacked.len()).unwrap_or(u8::MAX)
    }

    /// The session after a lost connection. The crate ends every stream and answers everyone who
    /// waits, and a new connect starts with an empty pool, free identifiers and no subscription.
    /// The server keeps the session: what it had not seen acknowledged comes again.
    fn reconnected(&self, config: &Config) -> Self {
        let mut next = Self::new(config);
        next.losses = self.losses + 1;
        next.redeliver.clone_from(&self.redeliver);
        let wire = self.wire.iter().filter_map(|packet| match packet {
            Packet::Publish(msg) => Some(msg),
            _ => None,
        });
        let client = self
            .queues
            .iter()
            .flatten()
            .chain(&self.held)
            .chain(&self.rx)
            .chain(&self.copying)
            .chain(&self.parked);
        let unsettled = wire
            .chain(client)
            .filter(|msg| msg.q1 && msg.owner)
            .map(|msg| msg.sub)
            .chain(
                self.handlers
                    .iter()
                    .flat_map(|h| h.held.iter().map(|held| (h.sub, held)))
                    .filter(|(_, (q1, owner))| *q1 && *owner)
                    .map(|(sub, _)| sub),
            )
            .chain(self.unacked.iter().copied());
        for sub in unsettled {
            next.redeliver[usize::from(sub)] += 1;
        }
        next
    }

    /// The client's deliveries of one subscription, oldest first by `seq`.
    fn client(&self, sub: u8) -> impl Iterator<Item = &Msg> {
        self.queues
            .iter()
            .flatten()
            .chain(&self.held)
            .chain(&self.rx)
            .chain(&self.copying)
            .chain(&self.parked)
            .filter(move |msg| msg.sub == sub)
    }

    /// Renumbers each subscription's deliveries by rank, so the state space stays finite.
    fn renumber(&mut self) {
        for sub in 0..u8::try_from(self.queues.len()).unwrap_or(0) {
            let mut all: Vec<&mut Msg> = self
                .wire
                .iter_mut()
                .filter_map(|packet| match packet {
                    Packet::Publish(msg) => Some(msg),
                    _ => None,
                })
                .chain(self.queues.iter_mut().flatten())
                .chain(&mut self.held)
                .chain(&mut self.rx)
                .chain(&mut self.copying)
                .chain(&mut self.parked)
                .filter(|msg| msg.sub == sub)
                .collect();
            let mut seqs: Vec<u8> = all.iter().map(|msg| msg.seq).collect();
            seqs.sort_unstable();
            seqs.dedup();
            for msg in &mut all {
                msg.seq = u8::try_from(seqs.partition_point(|seq| *seq < msg.seq)).unwrap_or(0);
            }
        }
        self.handlers.sort_unstable();
    }

    /// The copy of `msg` the second subscription gets: newer than all it holds, older than all
    /// that is still on the wire.
    pub(crate) fn copy_for_second(&mut self, msg: Msg) -> Msg {
        let seq = self.client(1).map(|m| m.seq + 1).max().unwrap_or(0);
        for packet in &mut self.wire {
            if let Packet::Publish(m) = packet
                && m.sub == 1
            {
                m.seq = m.seq.saturating_add(seq + 1);
            }
        }
        Msg {
            sub: 1,
            seq,
            owner: false,
            fan: false,
            ..msg
        }
    }

    /// Hands held deliveries to the queue of `sub`.
    pub(crate) fn release_held(&mut self, sub: u8) {
        let (released, kept): (Vec<_>, Vec<_>) =
            self.held.drain(..).partition(|msg| msg.sub == sub);
        self.held = kept;
        self.queues[usize::from(sub)].extend(released);
    }
}

/// Every step of the server, the openings and the handlers.
fn world<R: Runner>(
    config: &Config,
    state: &State,
    out: &mut Vec<(Step, State)>,
) -> Result<(), &'static str> {
    if state.ended {
        return Ok(());
    }
    answers::<R>(config, state, out);

    let on_wire = state
        .wire
        .iter()
        .filter(|packet| matches!(packet, Packet::Publish(_)))
        .count();
    let blocked = state.handlers.iter().any(|h| h.blocked);

    // The server: what it resends first, then `QoS` 0 without limit and `QoS` 1 up to the receive
    // maximum.
    let persistent = config.resumed || state.losses > 0;
    let resending = state.redeliver.iter().any(|&left| left > 0);
    for sub in 0..config.subs {
        let resend = state.redeliver[usize::from(sub)] > 0;
        if !(persistent || state.asked(sub))
            || on_wire >= usize::from(config.wire)
            || (resending && !resend)
        {
            continue;
        }
        for q1 in [false, true] {
            if (resend && !q1) || (!resend && q1 && state.in_flight() >= config.rmax) {
                continue;
            }
            let fan = config.fan && sub == 0 && (persistent || state.asked(1));
            let msg = Msg {
                sub,
                q1,
                seq: 200,
                owner: true,
                fan,
            };
            let mut next = state.clone();
            if resend {
                next.redeliver[usize::from(sub)] -= 1;
            }
            next.wire.push(Packet::Publish(msg));
            out.push((Step::ServerSends(msg), next));
        }
    }

    // The runner reads the head of the wire.
    if let Some(&head) = state.wire.first()
        && R::may_read(config, state)
    {
        let mut next = state.clone();
        next.wire.remove(0);
        match head {
            Packet::Publish(msg) => {
                R::read(config, &mut next, msg);
                out.push((Step::ReadPublish(msg), next));
            }
            Packet::PubAck => {
                next.ids -= 1;
                // The heap runner sends the publish it read for, and what queued behind it.
                if let Some(handler) = next.handlers.iter_mut().find(|h| h.blocked) {
                    handler.blocked = false;
                    handler.left -= 1;
                    next.ids += 1;
                    next.wire.push(Packet::PubAck);
                    next.unacked.clear();
                }
                out.push((Step::ReadPubAck, next));
            }
            Packet::SubAck => {
                if !R::HEAP {
                    next.ids -= 1;
                    next.release_held(next.opened);
                }
                next.opened += 1;
                next.step = 0;
                out.push((Step::ReadSubAck, next));
            }
        }
    }

    // The subscriptions open one after another.
    if state.opened < config.subs {
        if state.step == 0 {
            let mut next = state.clone();
            next.step = 1;
            if config.rule.release_at_join {
                next.release_held(next.opened);
            }
            out.push((Step::Join, next));
        } else if state.step == 1 && !blocked && (R::HEAP || state.ids < config.pids) {
            let mut next = state.clone();
            next.step = 2;
            if R::HEAP {
                next.release_held(next.opened);
            } else {
                next.ids += 1;
            }
            next.wire.push(Packet::SubAck);
            out.push((Step::Subscribe, next));
        }
    }

    if state.losses < config.drops {
        out.push((Step::Lose, state.reconnected(config)));
    }

    handlers::<R>(config, state, out)?;
    Ok(())
}

/// The server drops an answer, and the runner gives up on an overdue one.
fn answers<R: Runner>(config: &Config, state: &State, out: &mut Vec<(Step, State)>) {
    for (at, packet) in state.wire.iter().enumerate() {
        let answer = match packet {
            Packet::SubAck => SUB_ACK,
            Packet::PubAck => PUB_ACK,
            Packet::Publish(_) => continue,
        };
        if config.lost & answer != 0 {
            let mut next = state.clone();
            next.wire.remove(at);
            out.push((Step::LoseAnswer, next));
        }
    }
    if config.deadline && state.awaited::<R>(config) != 0 {
        let mut next = state.clone();
        next.ended = true;
        next.wire.clear();
        // The publish in hand is answered "not sent", a SUBSCRIBE on its way "refused".
        for handler in next.handlers.iter_mut().filter(|handler| handler.blocked) {
            handler.blocked = false;
            handler.left = 0;
        }
        next.step = 0;
        out.push((Step::GiveUp, next));
    }
}

/// A handler takes what waits, publishes, and settles.
fn handlers<R: Runner>(
    config: &Config,
    state: &State,
    out: &mut Vec<(Step, State)>,
) -> Result<(), &'static str> {
    let blocked = state.handlers.iter().any(|h| h.blocked);
    let q0_held = state
        .handlers
        .iter()
        .flat_map(|h| &h.held)
        .filter(|(q1, _)| !q1)
        .count();
    for sub in 0..config.subs {
        let served = if config.embassy {
            state.opened == config.subs
        } else {
            sub < state.opened
        };
        let busy = state.handlers.iter().filter(|h| h.sub == sub).count();
        let queue = &state.queues[usize::from(sub)];
        if !served || busy >= usize::from(config.workers) || queue.is_empty() {
            continue;
        }
        if config.rule.reserve_id && state.free_ids(config) == 0 {
            continue;
        }
        let mut q0 = q0_held;
        let mut taken = 0;
        while taken < queue.len().min(usize::from(config.batch)) {
            if !queue[taken].q1 {
                if config
                    .rule
                    .handler_q0
                    .is_some_and(|most| q0 >= usize::from(most))
                {
                    break;
                }
                q0 += 1;
            }
            taken += 1;
        }
        if taken == 0 {
            continue;
        }
        let first = queue[0];
        if state.client(sub).any(|msg| msg.seq < first.seq) {
            return Err("a delivery overtook an older one of its subscription");
        }
        for publishes in 0..=config.publishes {
            let mut next = state.clone();
            let held = next.queues[usize::from(sub)]
                .drain(..taken)
                .map(|msg| (msg.q1, msg.owner))
                .collect();
            next.handlers.push(Handler {
                sub,
                held,
                left: publishes,
                blocked: false,
            });
            out.push((Step::Take { sub, publishes }, next));
        }
    }
    for (at, handler) in state.handlers.iter().enumerate() {
        let sub = handler.sub;
        if handler.left == 0 {
            let mut next = state.clone();
            let settled = next.handlers.remove(at);
            if blocked {
                let acks = settled.held.iter().filter(|(q1, own)| *q1 && *own).count();
                next.unacked.extend(std::iter::repeat_n(sub, acks));
                next.unacked.sort_unstable();
            }
            out.push((Step::Settle { sub }, next));
        } else if !blocked {
            // A reservation is the handler's own: only the others' count against it.
            let free = state.free_ids(config) + u8::from(config.rule.reserve_id);
            let mut next = state.clone();
            if free > 0 && state.ids < config.pids {
                next.ids += 1;
                next.handlers[at].left -= 1;
                next.wire.push(Packet::PubAck);
            } else if R::HEAP {
                next.handlers[at].blocked = true;
            } else {
                continue;
            }
            out.push((Step::Publish { sub }, next));
        }
    }
    Ok(())
}

pub(crate) struct Walk {
    pub(crate) states: usize,
    /// The most deliveries set aside at once.
    pub(crate) parked: usize,
}

pub(crate) struct Broken {
    pub(crate) why: String,
    pub(crate) trace: Vec<Step>,
}

impl std::fmt::Display for Broken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "{} ({} steps)", self.why, self.trace.len())?;
        for step in &self.trace {
            writeln!(f, "  {step:?}")?;
        }
        Ok(())
    }
}

/// Walks every reachable state breadth first; what it reports is a shortest order.
pub(crate) fn walk<R: Runner>(config: &Config) -> Result<Walk, Broken> {
    let mut first = State::new(config);
    R::settle(config, &mut first);
    let mut seen = HashMap::from([(first.clone(), 0u32)]);
    let mut states = vec![first];
    let mut parents: Vec<(u32, Step)> = vec![(0, Step::Join)];
    // For each answer, the states that can read it, and the steps that lead back from a state.
    let mut reads: Vec<u8> = vec![0];
    let mut back: Vec<Vec<u32>> = vec![Vec::new()];
    let mut most_parked = 0;

    let trace = |parents: &[(u32, Step)], mut at: u32| {
        let mut trace = Vec::new();
        while at != 0 {
            trace.push(parents[at as usize].1);
            at = parents[at as usize].0;
        }
        trace.reverse();
        trace
    };

    let mut at = 0;
    let mut out = Vec::new();
    while at < states.len() {
        let state = states[at].clone();
        let from = u32::try_from(at).expect("the walk fits in a u32");
        let stepped =
            world::<R>(config, &state, &mut out).and_then(|()| R::steps(config, &state, &mut out));
        if let Err(why) = stepped {
            return Err(Broken {
                why: why.into(),
                trace: trace(&parents, from),
            });
        }
        for (step, mut next) in std::mem::take(&mut out) {
            if let Step::Drop(msg) = step
                && (msg.q1 || state.awaited::<R>(config) == 0)
            {
                return Err(Broken {
                    why: "a delivery was dropped that must be kept".into(),
                    trace: trace(&parents, from),
                });
            }
            if next.ended && (next.step == 2 || next.handlers.iter().any(|h| h.blocked)) {
                return Err(Broken {
                    why: "the session ended with somebody still waiting".into(),
                    trace: trace(&parents, from),
                });
            }
            R::settle(config, &mut next);
            next.renumber();
            let env = matches!(step, Step::ServerSends(_) | Step::LoseAnswer | Step::Lose);
            match step {
                Step::ReadSubAck => reads[at] |= SUB_ACK,
                Step::ReadPubAck => reads[at] |= PUB_ACK,
                // The end of the session answers whatever is awaited.
                Step::GiveUp => reads[at] |= SUB_ACK | PUB_ACK,
                _ => {}
            }
            let to = if let Some(&to) = seen.get(&next) {
                to
            } else {
                let to = u32::try_from(states.len()).expect("the walk fits in a u32");
                assert!(to < 6_000_000, "the walk outgrew its limit: {config:?}");
                most_parked = most_parked.max(next.parked.len());
                seen.insert(next.clone(), to);
                states.push(next);
                parents.push((from, step));
                reads.push(0);
                back.push(Vec::new());
                if states[to as usize].parked.len() > usize::from(config.parked_bound) {
                    return Err(Broken {
                        why: format!("more than {} deliveries set aside", config.parked_bound),
                        trace: trace(&parents, to),
                    });
                }
                to
            };
            // A step of the server is never counted on to reach an answer.
            if !env {
                back[to as usize].push(from);
            }
        }
        at += 1;
    }

    let mut stalled: Option<(usize, &str)> = None;
    for (answer, name) in [(SUB_ACK, "SUBACK"), (PUB_ACK, "PUBACK")] {
        let mut can: Vec<bool> = reads.iter().map(|bits| bits & answer != 0).collect();
        let mut work: Vec<usize> = (0..states.len()).filter(|&s| can[s]).collect();
        while let Some(state) = work.pop() {
            for &from in &back[state] {
                if !can[from as usize] {
                    can[from as usize] = true;
                    work.push(from as usize);
                }
            }
        }
        let found =
            (0..states.len()).find(|&s| !can[s] && states[s].awaited::<R>(config) & answer != 0);
        if let Some(found) = found
            && stalled.is_none_or(|(at, _)| found < at)
        {
            stalled = Some((found, name));
        }
    }
    match stalled {
        Some((at, name)) => Err(Broken {
            why: format!("the awaited {name} can never be read"),
            trace: trace(&parents, u32::try_from(at).expect("the walk fits in a u32")),
        }),
        None => Ok(Walk {
            states: states.len(),
            parked: most_parked,
        }),
    }
}

/// The walk finds nothing.
pub(crate) fn holds<R: Runner>(config: &Config) -> Walk {
    walk::<R>(config).unwrap_or_else(|broken| panic!("{config:?}\n{broken}"))
}

/// The walk finds what `why` names; the order is printed under `--nocapture`.
pub(crate) fn breaks<R: Runner>(config: &Config, why: &str) {
    let Err(broken) = walk::<R>(config) else {
        panic!("nothing broke, expected {why:?}: {config:?}");
    };
    std::println!("{config:?}\n{broken}");
    assert!(broken.why.contains(why), "{broken}");
}
