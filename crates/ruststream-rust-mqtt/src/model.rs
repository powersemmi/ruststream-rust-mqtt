//! A model of one session, walked over every order of its steps: the server, the handlers and the
//! openings of subscriptions are shared, and each variant's runner is a [`Runner`] beside the code
//! it describes (`fixed/model.rs`, `heap/model.rs`).
//!
//! The question it answers: from every reachable state in which somebody waits for an answer of the
//! server (a SUBACK, or a PUBACK once the packet identifiers are out), can that answer still be
//! read, or can the session still end? The server is never counted on to send anything more, and
//! it may drop an answer ([`Config::lost`]): then only the runner's deadline ([`Config::deadline`])
//! ends the wait, and everyone who waited is answered. It also checks that no `QoS` 1
//! delivery is dropped, and that a subscription's deliveries reach its handlers in order. A runner
//! checks bounds of its own in [`Runner::steps`].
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
    /// Whether the server's count still hangs on this one.
    pub(crate) owner: bool,
    /// Whether the packet reaches further subscriptions as well.
    pub(crate) fan: bool,
    /// Device variant: the shared packet this is a part of; 0 for a packet of one subscription.
    pub(crate) packet: u8,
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
    /// `true` for each `QoS` 1 delivery the handler holds, whether it owns the ack, and its
    /// [`Msg::packet`].
    pub(crate) held: Vec<(bool, bool, u8)>,
    /// Publishes still to make before it settles.
    left: u8,
    /// Its publish is the one the heap runner is sending.
    pub(crate) blocked: bool,
    /// It has no publish to make, so a turn of the executor is all it needs to settle.
    pub(crate) quick: bool,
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
    /// Heap variant: the subscription of each acknowledgement queued behind a publish the runner
    /// is still sending.
    pub(crate) unacked: Vec<u8>,
    /// Acknowledgements the server counts again by subscription: the ones it resends after a
    /// lost connection, before anything new.
    redeliver: Vec<u8>,
    /// The subscription of each packet a part of which ended without a settlement.
    pub(crate) abandoned: Vec<u8>,
    /// Device variant: the subscriptions, a bit each, whose stream was not polled after the wake
    /// that queued a delivery: nothing wakes them again.
    pub(crate) asleep: u8,
    /// How many times the connection was lost.
    losses: u8,
    /// The session is over: nothing happens after it.
    ended: bool,
}

/// The parts of the runners' rule a walk may take out, each to show what it is there for.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Rule {
    /// A `QoS` 0 delivery that finds no room is dropped, so the connection is always read.
    pub(crate) drop_q0: bool,
    /// Device variant: a queued `QoS` 0 delivery gives its buffer up to a `QoS` 1 one.
    pub(crate) evict_q0: bool,
    /// Device variant: only one whose buffer no handler reads.
    pub(crate) evict_whole: bool,
    /// Device variant: the handlers with only a settlement left run before anything is dropped.
    pub(crate) yields: bool,
    /// How many `QoS` 0 deliveries, parts included, the handlers may hold at once.
    pub(crate) handler_q0: Option<u8>,
    /// Device variant: a shared packet is acknowledged after its last part, not its first.
    pub(crate) after_last: bool,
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
    /// The first subscription's packets reach the others too (the heap variant: the second).
    pub(crate) fan: bool,
    /// The answers the server may drop: [`SUB_ACK`], [`PUB_ACK`].
    pub(crate) lost: u8,
    /// An awaited answer may be overdue, which ends the session.
    pub(crate) deadline: bool,
    /// How many times the connection may be lost, at any point.
    pub(crate) drops: u8,
    /// How many parts may end without a settlement: a nack, a handler that drops the message.
    pub(crate) abandons: u8,
    pub(crate) rule: Rule,
}

impl Config {
    pub(crate) const PLAIN: Self = Self {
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
        lost: 0,
        deadline: false,
        drops: 0,
        abandons: 0,
        rule: Rule {
            drop_q0: false,
            evict_q0: false,
            evict_whole: false,
            yields: false,
            handler_q0: None,
            after_last: false,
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
    Abandon {
        sub: u8,
    },
    Drop(Msg),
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

    /// The `QoS` 1 deliveries the server counts against its receive maximum.
    fn in_flight(state: &State) -> u8 {
        state.in_flight()
    }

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
    pub(crate) fn in_flight(&self) -> u8 {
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
            .filter(|msg| msg.q1 && msg.owner)
            .map(|msg| msg.packet);
        let handled = self
            .handlers
            .iter()
            .flat_map(|h| &h.held)
            .filter(|(q1, owner, _)| *q1 && *owner)
            .map(|&(_, _, packet)| packet);
        let counted = packets(msgs.chain(handled));
        u8::try_from(counted + self.unacked.len() + self.abandoned.len()).unwrap_or(u8::MAX)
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
            .chain(&self.rx);
        // A shared packet comes again once.
        let mut seen = Vec::new();
        let mut once = |packet: u8| {
            let new = packet == 0 || !seen.contains(&packet);
            seen.push(packet);
            new
        };
        let mut unsettled = self.unacked.clone();
        unsettled.extend(&self.abandoned);
        for msg in wire.chain(client).filter(|msg| msg.q1 && msg.owner) {
            if once(msg.packet) {
                unsettled.push(if msg.packet == 0 { msg.sub } else { 0 });
            }
        }
        for handler in &self.handlers {
            for &(q1, owner, packet) in &handler.held {
                if q1 && owner && once(packet) {
                    unsettled.push(if packet == 0 { handler.sub } else { 0 });
                }
            }
        }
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
                .filter(|msg| msg.sub == sub)
                .collect();
            let mut seqs: Vec<u8> = all.iter().map(|msg| msg.seq).collect();
            seqs.sort_unstable();
            seqs.dedup();
            for msg in &mut all {
                msg.seq = u8::try_from(seqs.partition_point(|seq| *seq < msg.seq)).unwrap_or(0);
            }
        }
        self.renumber_packets();
        self.handlers.sort_unstable();
    }

    /// Every [`Msg::packet`] the client holds.
    fn packet_ids(&mut self) -> impl Iterator<Item = &mut u8> {
        let msgs = self
            .queues
            .iter_mut()
            .flatten()
            .chain(&mut self.held)
            .chain(&mut self.rx)
            .map(|msg| &mut msg.packet);
        let handled = self.handlers.iter_mut().flat_map(|h| &mut h.held);
        msgs.chain(handled.map(|held| &mut held.2))
            .filter(|packet| **packet != 0)
    }

    fn renumber_packets(&mut self) {
        let mut ids: Vec<u8> = self.packet_ids().map(|id| *id).collect();
        ids.sort_unstable();
        ids.dedup();
        for id in self.packet_ids() {
            *id = u8::try_from(ids.partition_point(|other| *other < *id) + 1).unwrap_or(0);
        }
    }

    /// An identity for one more shared packet.
    pub(crate) fn new_packet(&mut self) -> u8 {
        self.packet_ids().map(|id| *id).max().unwrap_or(0) + 1
    }

    /// The copy of `msg` the subscription `sub` gets: newer than all it holds, older than all
    /// that is still on the wire.
    pub(crate) fn copy_for(&mut self, msg: Msg, sub: u8) -> Msg {
        let seq = self.client(sub).map(|m| m.seq + 1).max().unwrap_or(0);
        for packet in &mut self.wire {
            if let Packet::Publish(m) = packet
                && m.sub == sub
            {
                m.seq = m.seq.saturating_add(seq + 1);
            }
        }
        Msg {
            sub,
            seq,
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

/// How many packets the parts name: each unshared one, and each shared one once.
pub(crate) fn packets(parts: impl Iterator<Item = u8>) -> usize {
    let mut shared = Vec::new();
    let mut alone = 0;
    for packet in parts {
        if packet == 0 {
            alone += 1;
        } else if !shared.contains(&packet) {
            shared.push(packet);
        }
    }
    alone + shared.len()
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
            if (resend && !q1) || (!resend && q1 && R::in_flight(state) >= config.rmax) {
                continue;
            }
            let fan = config.fan && sub == 0 && (persistent || state.asked(1));
            let msg = Msg {
                sub,
                q1,
                seq: 200,
                owner: true,
                fan,
                packet: 0,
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

/// The handler at `at` ends without a settlement: its parts free their buffers, and the server
/// counts their packets until the session resumes.
fn abandon(state: &State, at: usize) -> State {
    let mut next = state.clone();
    let gone = next.handlers.remove(at);
    for (q1, owner, packet) in gone.held {
        if !q1 || !owner {
            continue;
        }
        if packet == 0 {
            next.abandoned.push(gone.sub);
        } else {
            next.abandoned.push(0);
            let queued = next.queues.iter_mut().flatten().chain(&mut next.held);
            for msg in queued.filter(|msg| msg.packet == packet) {
                msg.owner = false;
            }
            let handled = next.handlers.iter_mut().flat_map(|h| &mut h.held);
            for held in handled.filter(|held| held.2 == packet) {
                held.1 = false;
            }
        }
    }
    next.abandoned.sort_unstable();
    next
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
        .filter(|(q1, ..)| !q1)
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
                .map(|msg| (msg.q1, msg.owner, msg.packet))
                .collect();
            next.handlers.push(Handler {
                sub,
                held,
                left: publishes,
                blocked: false,
                quick: publishes == 0,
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
                let acks = settled.held.iter().filter(|(q1, own, _)| *q1 && *own);
                let acks = acks.count();
                next.unacked.extend(std::iter::repeat_n(sub, acks));
                next.unacked.sort_unstable();
            }
            out.push((Step::Settle { sub }, next));
            if state.abandoned.len() < usize::from(config.abandons) {
                out.push((Step::Abandon { sub }, abandon(state, at)));
            }
        } else if !blocked {
            let mut next = state.clone();
            if state.ids < config.pids {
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
                && msg.q1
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
                seen.insert(next.clone(), to);
                states.push(next);
                parents.push((from, step));
                reads.push(0);
                back.push(Vec::new());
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
