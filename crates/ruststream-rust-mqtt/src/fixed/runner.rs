//! [`MqttRunner`] of the device variant: the task that owns a broker's connection and speaks the
//! protocol from the broker's own buffers.
//!
//! The runner waits for the app to connect the broker, opens the connection, and then serves one
//! loop: packets from the server, commands from the broker's handles, and the keep-alive timer.
//! A packet is read straight into a receive buffer, exactly as long as its fixed header says, so
//! a PUBLISH stays where it arrived: the buffer moves into the delivery, which borrows its topic
//! and payload from it. The reader keeps one buffer to read into, so a PUBLISH leaves it for a
//! free one. While none is free the runner stops reading, unless an answer of the server is
//! awaited: the answer stands behind the deliveries, so it reads on, drops the `QoS` 0 ones that
//! find no buffer, and gives a `QoS` 1 or 2 one the buffer of a queued `QoS` 0 delivery.

use core::fmt;
use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use embassy_futures::select::{Either, Either3, select, select3};
use embassy_futures::yield_now;
use embedded_io_async::{Read, Write};
use heapless::Vec as FixedVec;
use ruststream::diagnostics::warn;
use ruststream::{HEADER_BYTES, HEADER_ENTRIES};
use zzq_proto::packet::decode_body;
use zzq_proto::property::{MAXIMUM_PACKET_SIZE, RECEIVE_MAXIMUM, SERVER_KEEP_ALIVE};
use zzq_proto::{Packet, PacketType, Version, fixed_header};

use crate::drops::Drops;
use crate::fixed::config::MqttConfig;
use crate::fixed::deadline::{Armed, Published, elapsed};
use crate::fixed::error::{Awaited, MqttError};
use crate::fixed::state::{
    Command, Held, IN_FLIGHT, InboundLease, Link, Mode, Name, OutboundLease, Sent, shares,
};
use crate::fixed::wire::{self, Unreadable};
use crate::network::Network;
use crate::qos::Qos;

/// The task that owns an [`MqttBroker`](crate::MqttBroker)'s connection.
///
/// [`MqttBroker::new`](crate::MqttBroker::new) returns it beside the broker, and it has to run
/// for the broker to connect: a device spawns it as a task of its own. It waits until the app
/// connects the broker, opens the connection, serves it until the app shuts the broker down or
/// the connection is lost, and then waits for the next connect.
///
/// # Examples
///
/// ```
/// use ruststream_rust_mqtt::{MqttRunner, Network};
///
/// /// The body of the board's MQTT task, over whatever network the board brings.
/// async fn mqtt_task(runner: MqttRunner, network: impl Network) -> ! {
///     runner.run(network).await
/// }
/// ```
#[must_use = "the broker connects only while its runner runs"]
pub struct MqttRunner<
    const MESSAGES: usize = 4,
    const PACKET: usize = 1024,
    const SUBSCRIPTIONS: usize = 8,
> {
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    config: MqttConfig,
}

impl<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> fmt::Debug
    for MqttRunner<MESSAGES, PACKET, SUBSCRIPTIONS>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttRunner")
            .field("address", &self.config.address())
            .finish_non_exhaustive()
    }
}

impl<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>
    MqttRunner<MESSAGES, PACKET, SUBSCRIPTIONS>
{
    pub(crate) const fn new(
        link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
        config: MqttConfig,
    ) -> Self {
        Self { link, config }
    }

    /// Serves the broker's connections over `network`, one session after another, for as long as
    /// the task runs.
    pub async fn run<N: Network>(self, mut network: N) -> ! {
        loop {
            self.link.connect_requested.wait().await;
            let ended = session(self.link, &self.config, &mut network).await;
            let error = ended.err();
            self.link.end_session(error);
            // A connect that never got an answer gets this one.
            self.link
                .connected
                .signal(Err(error.unwrap_or(MqttError::NotConnected)));
            self.link.closed.signal(());
        }
    }
}

/// The receive buffer the runner reads the next packet into, and how much of it holds bytes.
struct Reader<const MESSAGES: usize, const PACKET: usize> {
    buffer: Option<InboundLease<MESSAGES, PACKET>>,
    filled: usize,
}

/// Where a whole packet sits in the reader's buffer.
#[derive(Debug, Clone, Copy)]
struct Framed {
    header_len: usize,
    len: usize,
}

impl<const MESSAGES: usize, const PACKET: usize> Reader<MESSAGES, PACKET> {
    const fn new() -> Self {
        Self {
            buffer: None,
            filled: 0,
        }
    }

    /// Reads until a whole packet sits in the buffer, taking a free receive buffer first if the
    /// reader holds none. It reads no byte past the packet, so the next one starts at the front
    /// of the next buffer.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe, given a cancel-safe read of the stream: what was read stays in the buffer
    /// and the next call goes on from there.
    async fn fill<Stream: Read, const SUBSCRIPTIONS: usize>(
        &mut self,
        link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
        stream: &mut Stream,
    ) -> Result<Framed, MqttError> {
        loop {
            let buffer = match &mut self.buffer {
                Some(buffer) => buffer,
                held @ None => held.insert(link.inbound.take().await),
            };
            let bytes = &mut buffer.bytes;
            let want = match fixed_header(&bytes[..self.filled]) {
                Ok(Some(header)) => {
                    let len = header.packet_len();
                    if len > PACKET {
                        return Err(MqttError::PacketTooLarge {
                            size: len,
                            capacity: PACKET,
                        });
                    }
                    if self.filled == len {
                        return Ok(Framed {
                            header_len: header.header_len,
                            len,
                        });
                    }
                    len
                }
                Ok(None) => (self.filled + 1).max(2),
                Err(_) => {
                    return Err(MqttError::Connection(
                        "the server sent a malformed fixed header",
                    ));
                }
            };
            let read = stream
                .read(&mut bytes[self.filled..want])
                .await
                .map_err(|error| {
                    warn!(target: "ruststream::rust_mqtt", error = ?error, "a read of the MQTT connection failed");
                    MqttError::Connection("a read failed")
                })?;
            if read == 0 {
                return Err(MqttError::Connection("the server closed the connection"));
            }
            self.filled += read;
        }
    }

    /// The buffer holding the packet just read, for a delivery to keep; the next packet is read
    /// into `spare`.
    fn swap(
        &mut self,
        spare: InboundLease<MESSAGES, PACKET>,
    ) -> Option<InboundLease<MESSAGES, PACKET>> {
        self.filled = 0;
        self.buffer.replace(spare)
    }

    /// The packet just read, done with: the buffer reads the next one.
    const fn consume(&mut self) {
        self.filled = 0;
    }

    fn bytes(&self) -> &[u8] {
        self.buffer.as_ref().map_or(&[], |buffer| &buffer.bytes[..])
    }
}

/// Writes one packet and pushes it out.
async fn write<Stream: Write>(stream: &mut Stream, bytes: &[u8]) -> Result<(), MqttError> {
    let written = match stream.write_all(bytes).await {
        Ok(()) => stream.flush().await,
        Err(error) => Err(error),
    };
    written.map_err(|error| {
        warn!(target: "ruststream::rust_mqtt", error = ?error, "a write of the MQTT connection failed");
        MqttError::Connection("a write failed")
    })
}

/// One session: the connection, the CONNECT handshake, and the serving loop.
async fn session<
    N: Network,
    const MESSAGES: usize,
    const PACKET: usize,
    const SUBSCRIPTIONS: usize,
>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    config: &MqttConfig,
    network: &mut N,
) -> Result<(), MqttError> {
    let address = config.address();
    let (host, port) = config.endpoint()?;
    let mut stream = network.connect(host, port).await.map_err(|error| {
        warn!(target: "ruststream::rust_mqtt", address = %address, error = ?error, "the MQTT connection could not be opened");
        MqttError::Connect {
            address,
            reason: "the network could not open the connection",
        }
    })?;

    let receive_maximum = shares(MESSAGES).server;
    {
        let mut buffer = link.outbound.take().await;
        let len = wire::connect(&mut buffer.bytes, config, receive_maximum, PACKET)?;
        write(&mut stream, &buffer.bytes[..len]).await?;
    }
    let mut reader = Reader::<MESSAGES, PACKET>::new();
    let framed = reader.fill(link, &mut stream).await?;
    let (keep_alive, server_receive, server_maximum) = {
        let bytes = reader.bytes();
        match decode_body(bytes[0], &bytes[framed.header_len..framed.len], Version::V5) {
            Ok(Packet::ConnAck(connack)) if connack.code < 0x80 => {
                let properties = connack.properties;
                let keep_alive = properties.get_int(SERVER_KEEP_ALIVE).map_or_else(
                    || config.keep_alive_interval(),
                    |seconds| Duration::from_secs(u64::from(seconds)),
                );
                let receive = properties
                    .get_int(RECEIVE_MAXIMUM)
                    .map_or(IN_FLIGHT, |most| most as usize);
                let maximum = properties
                    .get_int(MAXIMUM_PACKET_SIZE)
                    .map_or(PACKET, |most| most as usize);
                (keep_alive, receive, maximum)
            }
            Ok(Packet::ConnAck(connack)) => {
                return Err(MqttError::Refused {
                    address,
                    code: connack.code,
                });
            }
            _ => {
                return Err(MqttError::Connection(
                    "the server answered the CONNECT with another packet",
                ));
            }
        }
    };
    reader.consume();

    link.begin_session(Mode::Wire, server_receive, server_maximum);
    link.connected.signal(Ok(()));
    let mut state = State::new();
    let served = serve::<N, _, MESSAGES, PACKET, SUBSCRIPTIONS>(
        link,
        &mut stream,
        &mut reader,
        &mut state,
        keep_alive,
    )
    .await;
    state.published.report();
    if served.is_ok() {
        // The session is over whichever way the DISCONNECT goes.
        let mut buf = [0; 4];
        let len = wire::disconnect(&mut buf);
        if write(&mut stream, &buf[..len]).await.is_ok() {
            N::close(stream).await;
        }
    }
    served
}

/// Whether the session goes on after a step.
enum Step {
    Continue,
    Stop,
}

/// Where a `QoS` 2 delivery stands between its PUBLISH and the server's PUBREL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// Handed to its subscription; the handler has not settled it.
    Delivered,
    /// The handler settled it and the PUBREC went out.
    Received,
}

/// A PUBLISH that reached several subscriptions: each gets a copy in a receive buffer of its own,
/// and the first one keeps the buffer the packet arrived in.
struct Copying<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> {
    source: InboundLease<MESSAGES, PACKET>,
    targets: FixedVec<usize, SUBSCRIPTIONS>,
    next: usize,
}

/// What the runner keeps between the steps of one session.
struct State<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> {
    /// Subscribes the server has not answered yet, by packet identifier.
    subscribing: FixedVec<(u16, Held), IN_FLIGHT>,
    /// The `QoS` 2 deliveries the server has not released yet.
    exactly_once: FixedVec<(u16, Stage), MESSAGES>,
    copying: Option<Copying<MESSAGES, PACKET, SUBSCRIPTIONS>>,
    /// A PUBLISH waits in the reader's buffer for a free one to take its place.
    stalled: bool,
    drops: Drops,
    published: Published,
    /// A handle waits for a packet identifier, as far as the runner has heard.
    wanted: bool,
}

impl<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>
    State<MESSAGES, PACKET, SUBSCRIPTIONS>
{
    const fn new() -> Self {
        Self {
            subscribing: FixedVec::new(),
            exactly_once: FixedVec::new(),
            copying: None,
            stalled: false,
            drops: Drops::new(),
            published: Published::new(),
            wanted: false,
        }
    }

    fn stage(&self, packet: u16) -> Option<Stage> {
        self.exactly_once
            .iter()
            .find(|(held, _)| *held == packet)
            .map(|(_, stage)| *stage)
    }

    fn set_stage(&mut self, packet: u16, stage: Stage) {
        match self
            .exactly_once
            .iter_mut()
            .find(|(held, _)| *held == packet)
        {
            Some((_, held)) => *held = stage,
            // The session's receive maximum bounds the `QoS` 2 deliveries in flight below the
            // count of receive buffers.
            None => {
                let _ = self.exactly_once.push((packet, stage));
            }
        }
    }

    fn release(&mut self, packet: u16) {
        self.exactly_once.retain(|(held, _)| *held != packet);
    }

    /// Whether a delivery waits for a buffer, which stops the reading.
    const fn waits_for_a_buffer(&self) -> bool {
        self.stalled || self.copying.is_some()
    }

    /// Whether an answer of the server is awaited, behind the deliveries it sent before it.
    fn awaits_an_answer(&self, link: &Link<MESSAGES, PACKET, SUBSCRIPTIONS>) -> bool {
        !self.subscribing.is_empty() || link.identifier_is_wanted()
    }
}

/// How many packets are read before a turn looks at the commands and the ping timer first: a
/// socket that always has a packet would keep both waiting for as long as it does.
const PACKETS_IN_A_ROW: u32 = 32;

/// The keep-alive timer: due once nothing went out for the interval, never when pings are off.
async fn ping_after<N: Network>(keep_alive: Duration) {
    if keep_alive.is_zero() {
        core::future::pending::<()>().await;
    }
    N::sleep(keep_alive).await;
}

/// What woke the serving loop.
enum Woken<const MESSAGES: usize, const PACKET: usize> {
    Packet(Result<Framed, MqttError>),
    Buffer(InboundLease<MESSAGES, PACKET>),
    Command(Command<PACKET>),
    Ping,
    /// The oldest SUBSCRIBE has waited for its SUBACK past the keep-alive.
    SubackOverdue,
    /// A publish has waited for an identifier past the keep-alive with no acknowledgement.
    IdentifierOverdue,
}

/// The serving loop of an open session.
async fn serve<
    N: Network,
    Stream: Read + Write,
    const MESSAGES: usize,
    const PACKET: usize,
    const SUBSCRIPTIONS: usize,
>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    stream: &mut Stream,
    reader: &mut Reader<MESSAGES, PACKET>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    keep_alive: Duration,
) -> Result<(), MqttError> {
    let mut ping = pin!(ping_after::<N>(keep_alive));
    // Without a keep-alive no wait has a limit, and neither timer is armed.
    let limited = !keep_alive.is_zero();
    let mut suback = pin!(None);
    let mut suback_armed = Armed::new();
    let mut identifier = pin!(None);
    let mut identifier_armed = Armed::new();
    // The identifier timer has run out: it is put away before it is polled again, and what it was
    // armed for stays, so the next wait finds the limit over.
    let mut lapsed = false;
    let mut packets = 0;
    loop {
        if state.drops.is_due() && !state.awaits_an_answer(link) {
            Drops::report(state.drops.due());
        }
        if state.waits_for_a_buffer() && give_buffer(link, reader, state, None) {
            // A dropped delivery leaves the read ready at once: the other tasks of the executor
            // get their turn here.
            yield_now().await;
        }
        let oldest = state.subscribing.first().map(|(packet, _)| *packet);
        suback_armed.arm(oldest.filter(|_| limited), suback.as_mut(), || {
            N::sleep(keep_alive)
        });
        if lapsed {
            lapsed = false;
            identifier.set(None);
        }
        // A waiter that is given an identifier, or gives up, is not heard of again, so the wait
        // is looked at anew; one that still waits after that says so when it is polled.
        state.wanted = state.wanted && link.identifier_is_wanted();
        // One limit from the first wait that found every identifier taken: only an acknowledgement
        // or a freed identifier starts it anew, and a waiter that leaves does not.
        if state.wanted && limited {
            let progress = (state.published.acknowledgements(), link.freed_identifiers());
            identifier_armed.arm(Some(progress), identifier.as_mut(), || N::sleep(keep_alive));
            if identifier.as_ref().as_pin_ref().is_none() {
                return Err(MqttError::NoAnswer {
                    awaited: Awaited::Acknowledgement,
                    waited: keep_alive,
                });
            }
        }
        // The limits come first: a socket that always has a packet must not outlast them.
        let overdue = select(elapsed(suback.as_mut()), elapsed(identifier.as_mut()));
        // A socket that always has a packet keeps the commands and the ping waiting. After
        // `PACKETS_IN_A_ROW` of them the other tasks of the executor get their turn, and then
        // both are looked at before the socket. A turn of its own, and not a branch of the read:
        // the reads between two turns carry nothing of it.
        let mut turn = None;
        if packets == PACKETS_IN_A_ROW && !state.waits_for_a_buffer() {
            packets = 0;
            yield_now().await;
            turn = match link.commands.try_receive() {
                Ok(command) => Some(Woken::Command(command)),
                Err(_) => poll_fn(|cx| Poll::Ready(ping.as_mut().poll(cx).is_ready()))
                    .await
                    .then_some(Woken::Ping),
            };
        }
        let woken = if let Some(woken) = turn {
            woken
        } else if state.waits_for_a_buffer() {
            let work = select3(link.inbound.take(), link.commands.receive(), ping.as_mut());
            match select(overdue, work).await {
                Either::First(Either::First(())) => Woken::SubackOverdue,
                Either::First(Either::Second(())) => Woken::IdentifierOverdue,
                Either::Second(Either3::First(buffer)) => Woken::Buffer(buffer),
                Either::Second(Either3::Second(command)) => Woken::Command(command),
                Either::Second(Either3::Third(())) => Woken::Ping,
            }
        } else {
            let work = select3(
                reader.fill(link, stream),
                link.commands.receive(),
                ping.as_mut(),
            );
            match select(overdue, work).await {
                Either::First(Either::First(())) => Woken::SubackOverdue,
                Either::First(Either::Second(())) => Woken::IdentifierOverdue,
                Either::Second(Either3::First(framed)) => Woken::Packet(framed),
                Either::Second(Either3::Second(command)) => Woken::Command(command),
                Either::Second(Either3::Third(())) => Woken::Ping,
            }
        };
        let step = match woken {
            Woken::Packet(framed) => {
                packets += 1;
                on_packet(link, stream, reader, state, framed?).await?
            }
            Woken::Buffer(buffer) => {
                give_buffer(link, reader, state, Some(buffer));
                Step::Continue
            }
            // Nothing is written for it, so the ping is not put off.
            Woken::Command(Command::IdentifierWanted) => {
                state.wanted = link.identifier_is_wanted();
                Step::Continue
            }
            Woken::Command(command) => {
                // A waiter that found the channel full said nothing, and the commands that
                // filled it are the reason to look.
                if !state.wanted && link.a_word_was_lost() {
                    state.wanted = link.identifier_is_wanted();
                }
                ping.set(ping_after::<N>(keep_alive));
                on_command(link, stream, state, command).await?
            }
            Woken::Ping => {
                let mut buf = [0; 4];
                let len = wire::ping(&mut buf);
                write(stream, &buf[..len]).await?;
                ping.set(ping_after::<N>(keep_alive));
                Step::Continue
            }
            Woken::SubackOverdue => return Err(give_up_on_suback(link, state, keep_alive)),
            // Whether it ends the session is for the top of the loop: it does where somebody waits.
            Woken::IdentifierOverdue => {
                lapsed = true;
                state.wanted = link.identifier_is_wanted();
                Step::Continue
            }
        };
        if matches!(step, Step::Stop) {
            return Ok(());
        }
    }
}

/// Answers the oldest SUBSCRIBE, whose SUBACK is overdue, and gives the error the session ends
/// with.
fn give_up_on_suback<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    waited: Duration,
) -> MqttError {
    let (_, held) = state.subscribing.remove(0);
    let source = link.table.lock(|table| table.borrow().source(held));
    let filter = source.as_ref().and_then(|source| match source.filter {
        Name::Static(filter) => Some(filter),
        Name::Built(_) => None,
    });
    let error = MqttError::NoAnswer {
        awaited: Awaited::Suback { filter },
        waited,
    };
    if let Some(source) = &source {
        warn!(
            target: "ruststream::rust_mqtt",
            filter = %source.filter.as_str(),
            "the MQTT server did not answer a subscription within the keep-alive interval"
        );
    }
    link.subscribed[held.index].signal((held.generation, Err(error)));
    error
}

/// Sends a PUBACK, PUBREC, PUBREL or PUBCOMP.
async fn send_ack<Stream: Write>(
    stream: &mut Stream,
    kind: PacketType,
    packet: u16,
) -> Result<(), MqttError> {
    let mut buf = [0; 4];
    let len = wire::ack(&mut buf, kind, packet);
    write(stream, &buf[..len]).await
}

/// Acknowledges a delivery no subscription takes or none can read, so the server's window does
/// not shrink by it.
async fn acknowledge_unrouted<Stream: Write>(
    stream: &mut Stream,
    qos: Qos,
    packet: u16,
) -> Result<(), MqttError> {
    match qos {
        Qos::AtMostOnce => Ok(()),
        Qos::AtLeastOnce => send_ack(stream, PacketType::PubAck, packet).await,
        Qos::ExactlyOnce => send_ack(stream, PacketType::PubRec, packet).await,
    }
}

/// Answers one packet from the server.
async fn on_packet<
    Stream: Read + Write,
    const MESSAGES: usize,
    const PACKET: usize,
    const SUBSCRIPTIONS: usize,
>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    stream: &mut Stream,
    reader: &mut Reader<MESSAGES, PACKET>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    framed: Framed,
) -> Result<Step, MqttError> {
    let first = reader.bytes()[0];
    if first >> 4 == PacketType::Publish as u8 {
        return deliver(link, stream, reader, state, framed)
            .await
            .map(|()| Step::Continue);
    }
    let decoded = {
        let bytes = reader.bytes();
        decode_body(first, &bytes[framed.header_len..framed.len], Version::V5)
    };
    let packet = match decoded {
        Ok(packet) => packet,
        Err(error) => {
            warn!(target: "ruststream::rust_mqtt", error = %error, "the MQTT server sent a malformed packet");
            return Err(MqttError::Connection("the server sent a malformed packet"));
        }
    };
    // What the packet says is read before the buffer is reused.
    let step = match packet {
        Packet::PubRec(ack) if ack.reason < 0x80 => {
            state.published.answered();
            Reaction::Send(PacketType::PubRel, ack.pkid)
        }
        Packet::PubAck(ack) => acknowledged(link, state, Qos::AtLeastOnce, ack.pkid),
        // A refused PUBREC ends the exchange as a PUBCOMP does.
        Packet::PubComp(ack) | Packet::PubRec(ack) => {
            acknowledged(link, state, Qos::ExactlyOnce, ack.pkid)
        }
        Packet::PubRel(ack) => {
            state.release(ack.pkid);
            Reaction::Send(PacketType::PubComp, ack.pkid)
        }
        Packet::SubAck(suback) => Reaction::Subscribed {
            packet: suback.pkid,
            code: suback.codes.first().copied().unwrap_or(0x80),
        },
        Packet::Disconnect(disconnect) => {
            return Err(MqttError::Disconnected {
                code: disconnect.reason,
            });
        }
        Packet::PingResp | Packet::UnsubAck(_) | Packet::Auth(_) => Reaction::None,
        Packet::ConnAck(_)
        | Packet::Connect(_)
        | Packet::Publish(_)
        | Packet::Subscribe(_)
        | Packet::Unsubscribe(_)
        | Packet::PingReq => {
            return Err(MqttError::Connection(
                "the server sent a packet a client never receives",
            ));
        }
    };
    reader.consume();
    match step {
        Reaction::None => {}
        Reaction::Send(kind, packet) => send_ack(stream, kind, packet).await?,
        Reaction::Subscribed { packet, code } => subscribed(link, state, packet, code),
    }
    Ok(Step::Continue)
}

/// A publish the server is done with gives its identifier back.
fn acknowledged<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    qos: Qos,
    packet: u16,
) -> Reaction {
    state.published.answered();
    state.published.finished(qos);
    link.release_packet(packet);
    Reaction::None
}

/// What the runner does about a control packet once its buffer is free again.
enum Reaction {
    None,
    Send(PacketType, u16),
    Subscribed { packet: u16, code: u8 },
}

/// Answers the subscription whose SUBSCRIBE the server answered, and hands it the held
/// deliveries its filter matches.
fn subscribed<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    packet: u16,
    code: u8,
) {
    link.release_packet(packet);
    let Some(at) = state
        .subscribing
        .iter()
        .position(|(waiting, _)| *waiting == packet)
    else {
        return;
    };
    // In order, so that the first one stays the oldest.
    let (_, held) = state.subscribing.remove(at);
    let source = link.table.lock(|table| table.borrow().source(held));
    let result = if code < 0x80 {
        Ok(())
    } else {
        if let Some(source) = &source {
            warn!(
                target: "ruststream::rust_mqtt",
                filter = %source.filter.as_str(),
                code = code,
                "the MQTT server refused a subscription"
            );
        }
        Err(MqttError::Subscribe { code })
    };
    link.subscribed[held.index].signal((held.generation, result));
}

/// Reads the PUBLISH in the reader's buffer and hands it to the subscriptions it was sent for.
async fn deliver<
    Stream: Write,
    const MESSAGES: usize,
    const PACKET: usize,
    const SUBSCRIPTIONS: usize,
>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    stream: &mut Stream,
    reader: &mut Reader<MESSAGES, PACKET>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    framed: Framed,
) -> Result<(), MqttError> {
    let Some(buffer) = reader.buffer.as_mut() else {
        return Ok(());
    };
    let read = wire::read_publish(buffer, framed.header_len, framed.len, link.session());
    let (qos, packet) = (buffer.qos, buffer.packet);
    match read {
        Ok(()) => {}
        Err(Unreadable::Malformed) => {
            return Err(MqttError::Connection("the server sent a malformed PUBLISH"));
        }
        Err(Unreadable::Alias) => {
            // The session announces no topic alias, so a server that sends one breaks the
            // protocol; the delivery has no topic to route by and is acknowledged away.
            reader.consume();
            return acknowledge_unrouted(stream, qos, packet).await;
        }
        Err(Unreadable::Headers) => {
            warn!(
                target: "ruststream::rust_mqtt",
                topic = %buffer.topic(),
                entries = HEADER_ENTRIES,
                bytes = HEADER_BYTES,
                "an MQTT delivery carries more properties than the fixed headers of a message hold; it is acknowledged and dropped"
            );
            reader.consume();
            return acknowledge_unrouted(stream, qos, packet).await;
        }
    }
    if qos == Qos::ExactlyOnce {
        match state.stage(packet) {
            // A PUBLISH the server sends again after the handler received it: the handshake
            // moved on, so the PUBREC goes out again and nothing new reaches the handler.
            Some(Stage::Received) => {
                reader.consume();
                return send_ack(stream, PacketType::PubRec, packet).await;
            }
            Some(Stage::Delivered) => {
                reader.consume();
                return Ok(());
            }
            None => {}
        }
    }
    if let Some(spare) = link.inbound.try_take() {
        if let Some(delivery) = reader.swap(spare) {
            route(link, state, delivery);
        }
    } else {
        state.stalled = true;
        if give_buffer(link, reader, state, None) {
            yield_now().await;
        }
    }
    Ok(())
}

/// Routes `delivery` to the subscriptions it was sent for.
fn route<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    delivery: InboundLease<MESSAGES, PACKET>,
) {
    let (qos, packet) = (delivery.qos, delivery.packet);
    if qos == Qos::ExactlyOnce {
        state.set_stage(packet, Stage::Delivered);
    }
    let mut targets = FixedVec::<usize, SUBSCRIPTIONS>::new();
    let routed = link.table.lock(|table| {
        let mut table = table.borrow_mut();
        table.reach(&delivery.identifiers, delivery.topic(), |member, _| {
            let _ = targets.push(member);
        });
        match targets[..] {
            // A `QoS` 0 delivery nobody takes is gone, as at-most-once allows; an acknowledged
            // one waits for its subscription. It is held under the lock that found no route, so
            // a subscription that joins finds it.
            [] => {
                if qos != Qos::AtMostOnce {
                    table.hold(delivery);
                }
                None
            }
            [only] => {
                table.push(only, delivery);
                None
            }
            _ => Some(delivery),
        }
    });
    let Some(delivery) = routed else {
        return;
    };
    state.copying = Some(Copying {
        source: delivery,
        targets,
        next: 1,
    });
    // The copies take free buffers as they come; the loop waits for each one while it serves the
    // handles.
    while let Some(copy) = link.inbound.try_take() {
        next_copy(link, state, Some(copy));
        if state.copying.is_none() {
            break;
        }
    }
}

/// Moves on the delivery that waits for a buffer: with `spare` or a free one where there is one,
/// and while an answer is awaited by dropping a `QoS` 0 delivery, which the return says.
fn give_buffer<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    reader: &mut Reader<MESSAGES, PACKET>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    spare: Option<InboundLease<MESSAGES, PACKET>>,
) -> bool {
    let spare = spare.or_else(|| link.inbound.try_take());
    if let Some(copying) = &state.copying {
        let (qos, bytes) = (copying.source.qos, copying.source.payload().len());
        let target = copying.targets[copying.next];
        if spare.is_some() {
            next_copy(link, state, spare);
            return false;
        }
        if !state.awaits_an_answer(link) {
            return false;
        }
        if qos == Qos::AtMostOnce {
            count_drop(link, state, target, bytes);
            next_copy(link, state, None);
            return true;
        }
        let evicted = evict(link, state);
        let dropped = evicted.is_some();
        if dropped {
            next_copy(link, state, evicted);
        }
        return dropped;
    }
    let Some(waiting) = reader.buffer.as_ref().filter(|_| state.stalled) else {
        return false;
    };
    if let Some(spare) = spare {
        state.stalled = false;
        if let Some(delivery) = reader.swap(spare) {
            route(link, state, delivery);
        }
        return false;
    }
    let (qos, bytes) = (waiting.qos, waiting.payload().len());
    let reached = link.table.lock(|table| {
        table
            .borrow()
            .reached(&waiting.identifiers, waiting.topic())
    });
    // A `QoS` 0 delivery nobody takes needs no buffer.
    if qos == Qos::AtMostOnce {
        if let Some(target) = reached {
            if !state.awaits_an_answer(link) {
                return false;
            }
            count_drop(link, state, target, bytes);
        }
        state.stalled = false;
        reader.consume();
        return reached.is_some();
    }
    if !state.awaits_an_answer(link) {
        return false;
    }
    let Some(evicted) = evict(link, state) else {
        return false;
    };
    state.stalled = false;
    if let Some(delivery) = reader.swap(evicted) {
        route(link, state, delivery);
    }
    true
}

/// The buffer of a queued `QoS` 0 delivery, which is dropped for it.
fn evict<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
) -> Option<InboundLease<MESSAGES, PACKET>> {
    let (evicted, subscription) = link.table.lock(|table| table.borrow_mut().evict_qos0())?;
    count_drop(link, state, subscription, evicted.payload().len());
    Some(evicted)
}

/// Counts a `QoS` 0 delivery of `bytes` dropped from `subscription`, and says so at the first of
/// the session.
fn count_drop<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    subscription: usize,
    bytes: usize,
) {
    if state.drops.count() {
        let filter = link.table.lock(|table| table.borrow().filter(subscription));
        warn!(
            target: "ruststream::rust_mqtt",
            filter = %filter.as_str(),
            bytes = bytes,
            messages = MESSAGES,
            "every receive buffer is held while the server's answer is awaited: QoS 0 deliveries are dropped; MESSAGES of `MqttState` sets how many there are"
        );
    }
}

/// Fills `copy` with the next copy of the packet being copied, or passes that copy over where
/// there is none, and hands the packet itself to its first subscription once every other has had
/// its turn.
fn next_copy<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    copy: Option<InboundLease<MESSAGES, PACKET>>,
) {
    let Some(copying) = state.copying.as_mut() else {
        return;
    };
    if let Some(mut copy) = copy {
        copy.copy_from(&copying.source);
        // A copy settles nothing: the packet was sent once for every subscription, and the first
        // owns the acknowledgement.
        copy.packet = 0;
        let target = copying.targets[copying.next];
        link.table
            .lock(|table| table.borrow_mut().push(target, copy));
    }
    copying.next += 1;
    if copying.next == copying.targets.len()
        && let Some(copying) = state.copying.take()
    {
        let owner = copying.targets[0];
        link.table
            .lock(|table| table.borrow_mut().push(owner, copying.source));
    }
}

/// Carries out one command of a handle.
async fn on_command<
    Stream: Write,
    const MESSAGES: usize,
    const PACKET: usize,
    const SUBSCRIPTIONS: usize,
>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    stream: &mut Stream,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    command: Command<PACKET>,
) -> Result<Step, MqttError> {
    match command {
        Command::Send(buffer) => send(link, stream, state, buffer).await?,
        Command::Ack {
            packet,
            qos,
            session,
        } => {
            // An acknowledgement of a session that is gone names a packet the server no longer
            // waits for.
            if session == link.session() {
                match qos {
                    Qos::AtMostOnce => {}
                    Qos::AtLeastOnce => send_ack(stream, PacketType::PubAck, packet).await?,
                    Qos::ExactlyOnce => {
                        send_ack(stream, PacketType::PubRec, packet).await?;
                        state.set_stage(packet, Stage::Received);
                    }
                }
            }
        }
        Command::Shutdown => return Ok(Step::Stop),
        // The serving loop takes it before this.
        Command::IdentifierWanted => {}
    }
    Ok(Step::Continue)
}

/// Writes the packet a handle encoded, and answers it.
async fn send<
    Stream: Write,
    const MESSAGES: usize,
    const PACKET: usize,
    const SUBSCRIPTIONS: usize,
>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    stream: &mut Stream,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    buffer: OutboundLease<PACKET>,
) -> Result<(), MqttError> {
    if buffer.session != link.session() {
        // Encoded for a session that ended before the runner took it: its packet identifier
        // belongs to that session, and its sender was told the broker is not connected.
        link.refuse(buffer);
        return Ok(());
    }
    if let Sent::Publish(qos) = buffer.sent {
        state.published.written(qos);
    }
    if let Err(error) = write(stream, &buffer.bytes[..buffer.len]).await {
        match buffer.sent {
            Sent::Publish(_) => link.answer(
                buffer,
                Err(MqttError::Connection(
                    "a write failed: the outcome of the publish is unknown",
                )),
            ),
            Sent::Subscribe {
                subscription,
                generation,
                ..
            } => link.subscribed[subscription].signal((generation, Err(error))),
        }
        return Err(error);
    }
    match buffer.sent {
        Sent::Publish(_) => link.answer(buffer, Ok(())),
        Sent::Subscribe {
            packet,
            subscription,
            generation,
        } => {
            // The window holds as many identifiers as this list, so it has room.
            let _ = state.subscribing.push((
                packet,
                Held {
                    index: subscription,
                    generation,
                },
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    extern crate std;

    use core::future::Future;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use core::task::{Context, Waker};
    use std::boxed::Box;

    use embedded_io_async::{ErrorKind, ErrorType};

    use super::*;
    use crate::fixed::state::{Mode, MqttState};

    type Small = Link<3, 128, 1>;

    /// How many writes the stream takes before it fails, which ends a session that arms no limit.
    const WRITES: usize = 8;

    /// A server that says nothing and takes [`WRITES`] packets.
    #[derive(Default)]
    struct Mute {
        written: usize,
    }

    impl ErrorType for Mute {
        type Error = ErrorKind;
    }

    impl Read for Mute {
        async fn read(&mut self, _: &mut [u8]) -> Result<usize, ErrorKind> {
            core::future::pending().await
        }
    }

    impl Write for Mute {
        async fn write(&mut self, bytes: &[u8]) -> Result<usize, ErrorKind> {
            self.written += 1;
            if self.written > WRITES {
                return Err(ErrorKind::BrokenPipe);
            }
            Ok(bytes.len())
        }

        async fn flush(&mut self) -> Result<(), ErrorKind> {
            Ok(())
        }
    }

    /// A clock on which every wait is over at once.
    struct Instant;

    impl Network for Instant {
        type Stream<'net> = Mute;
        type Error = ErrorKind;

        async fn connect(&mut self, _: &str, _: u16) -> Result<Mute, ErrorKind> {
            Ok(Mute::default())
        }

        async fn sleep(_: Duration) {}
    }

    /// A clock that never ends a wait, and counts the waits begun.
    struct Still;

    static BEGUN: AtomicUsize = AtomicUsize::new(0);

    impl Network for Still {
        type Stream<'net> = Mute;
        type Error = ErrorKind;

        async fn connect(&mut self, _: &str, _: u16) -> Result<Mute, ErrorKind> {
            Ok(Mute::default())
        }

        async fn sleep(_: Duration) {
            BEGUN.fetch_add(1, Ordering::Relaxed);
            core::future::pending().await
        }
    }

    type Wait = core::pin::Pin<Box<dyn Future<Output = Option<u16>>>>;

    /// A session with its one identifier taken.
    fn full_window() -> &'static Small {
        let link: &'static Small = Box::leak(Box::new(MqttState::<3, 128, 1>::new())).split();
        link.begin_session(Mode::Wire, 1, 128);
        let mut context = Context::from_waker(Waker::noop());
        assert!(pin!(link.take_packet()).poll(&mut context).is_ready());
        link
    }

    /// A handle that waits for the identifier, polled once.
    fn waiting(link: &'static Small) -> Wait {
        let mut context = Context::from_waker(Waker::noop());
        let mut wait: Wait = Box::pin(link.take_packet());
        assert!(wait.as_mut().poll(&mut context).is_pending());
        wait
    }

    #[test]
    fn a_waiter_that_found_the_channel_full_is_still_given_a_limit() {
        let link = full_window();
        // Acknowledgements of a session that is gone: the runner takes them and writes nothing.
        while link
            .commands
            .try_send(Command::Ack {
                packet: 1,
                qos: Qos::AtLeastOnce,
                session: 0,
            })
            .is_ok()
        {}
        let _wait = waiting(link);
        let mut reader = Reader::new();
        let mut state = State::new();
        let mut stream = Mute::default();
        let mut session = pin!(serve::<Instant, _, 3, 128, 1>(
            link,
            &mut stream,
            &mut reader,
            &mut state,
            Duration::from_secs(1),
        ));
        let mut context = Context::from_waker(Waker::noop());
        let ended = (0..1000).find_map(|_| match session.as_mut().poll(&mut context) {
            core::task::Poll::Ready(ended) => Some(ended),
            core::task::Poll::Pending => None,
        });
        assert!(
            matches!(
                ended,
                Some(Err(MqttError::NoAnswer {
                    awaited: Awaited::Acknowledgement,
                    ..
                }))
            ),
            "{ended:?}"
        );
    }

    #[test]
    fn the_word_of_a_waiter_does_not_put_off_the_ping() {
        let link = full_window();
        let mut reader = Reader::new();
        let mut state = State::new();
        let mut stream = Mute::default();
        let mut session = pin!(serve::<Still, _, 3, 128, 1>(
            link,
            &mut stream,
            &mut reader,
            &mut state,
            Duration::from_secs(1),
        ));
        let mut context = Context::from_waker(Waker::noop());
        // The first turn begins the wait of the ping.
        assert!(session.as_mut().poll(&mut context).is_pending());
        assert_eq!(BEGUN.load(Ordering::Relaxed), 1);
        let _wait = waiting(link);
        assert!(session.as_mut().poll(&mut context).is_pending());
        // The limit of the wait is the second: a ping put off would be a third.
        assert_eq!(BEGUN.load(Ordering::Relaxed), 2);
    }
}
