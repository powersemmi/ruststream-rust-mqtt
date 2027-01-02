//! [`MqttRunner`] of the device variant: the task that owns a broker's connection and speaks the
//! protocol from the broker's own buffers.
//!
//! The runner waits for the app to connect the broker, opens the connection, and then serves one
//! loop: packets from the server, commands from the broker's handles, and the keep-alive timer.
//! A packet is read straight into a receive buffer, exactly as long as its fixed header says, so
//! a PUBLISH stays where it arrived: every subscription it reaches gets a read of that buffer and
//! borrows the topic and payload from it. The connection is always read. The reader keeps one
//! buffer to read into and hands one on only when another is free: a `QoS` 0 delivery that finds
//! none is dropped, and a `QoS` 1 or 2 one takes the buffer of a queued `QoS` 0 delivery.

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
use spin::rwlock::RwLockWriteGuard;
use zzq_proto::packet::decode_body;
use zzq_proto::property::{MAXIMUM_PACKET_SIZE, RECEIVE_MAXIMUM, SERVER_KEEP_ALIVE};
use zzq_proto::{Packet, PacketType, Version, fixed_header};

use crate::drops::Drops;
use crate::fixed::config::MqttConfig;
use crate::fixed::deadline::{Armed, Published, elapsed};
use crate::fixed::error::{Awaited, MqttError};
use crate::fixed::state::{
    Command, Delivery, Filling, Held, IN_FLIGHT, Link, Mode, Name, OutboundLease, Sent, Table,
    shares,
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
struct Reader<const PACKET: usize> {
    buffer: Option<Filling<PACKET>>,
    filled: usize,
}

/// Where a whole packet sits in the reader's buffer.
#[derive(Debug, Clone, Copy)]
struct Framed {
    header_len: usize,
    len: usize,
}

impl<const PACKET: usize> Reader<PACKET> {
    const fn new() -> Self {
        Self {
            buffer: None,
            filled: 0,
        }
    }

    /// Reads until a whole packet sits in the buffer, taking a receive buffer first if the
    /// reader has none yet, which is the case at the start of the session alone. It reads no byte past the packet, so the next one starts at the front
    /// of the next buffer.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe, given a cancel-safe read of the stream: what was read stays in the buffer
    /// and the next call goes on from there.
    async fn fill<Stream: Read, const MESSAGES: usize, const SUBSCRIPTIONS: usize>(
        &mut self,
        link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
        stream: &mut Stream,
    ) -> Result<Framed, MqttError> {
        loop {
            let buffer = match &mut self.buffer {
                Some(buffer) => buffer,
                held @ None => {
                    let Some(free) = link.free_buffer() else {
                        unreachable!("no delivery exists before the session");
                    };
                    held.insert(free)
                }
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

    /// The buffer holding the packet just read, as a delivery; the next packet is read into
    /// `spare`.
    fn swap(&mut self, spare: Filling<PACKET>) -> Option<Delivery<PACKET>> {
        self.filled = 0;
        self.buffer.replace(spare).map(RwLockWriteGuard::downgrade)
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
    // One session per `MqttState` (`connect` consumes the broker), so no delivery holds a buffer
    // when the reader takes its first.
    let mut reader = Reader::new();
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
    let reason = match served {
        Ok(()) => Some(wire::NORMAL_DISCONNECTION),
        // The server's own log names the cause too.
        Err(MqttError::ReceiveMaximumExceeded { .. }) => Some(wire::RECEIVE_MAXIMUM_EXCEEDED),
        Err(_) => None,
    };
    if let Some(reason) = reason {
        // The session is over whichever way the DISCONNECT goes.
        let mut buf = [0; 4];
        let len = wire::disconnect(&mut buf, reason);
        if served.is_ok() {
            if write(&mut stream, &buf[..len]).await.is_ok() {
                N::close(stream).await;
            }
        } else {
            // A server that has broken the protocol may not be reading either. The write flushes,
            // and the connection is dropped after it.
            select(write(&mut stream, &buf[..len]), N::sleep(LAST_WORD)).await;
        }
    }
    served
}

/// How long the DISCONNECT of a session ended by a protocol error may take.
const LAST_WORD: Duration = Duration::from_secs(1);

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

/// What the runner keeps between the steps of one session.
struct State<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> {
    /// Subscribes the server has not answered yet, by packet identifier.
    subscribing: FixedVec<(u16, Held), IN_FLIGHT>,
    /// The `QoS` 2 deliveries the server has not released yet.
    exactly_once: FixedVec<(u16, Stage), MESSAGES>,
    /// The `QoS` 1 and 2 packets several subscriptions read and have not all settled: the packet
    /// identifier and the settlements still owed before the server gets its acknowledgement.
    split: FixedVec<(u16, u16), MESSAGES>,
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
            split: FixedVec::new(),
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

    /// Counts one subscription's settlement of `packet`, and says whether the server gets its
    /// acknowledgement now: at once for a packet one subscription reads, and with the last
    /// settlement for a shared one. A part dropped without a settlement leaves the packet
    /// unacknowledged, for a resumed session to bring again.
    fn settles(&mut self, packet: u16) -> bool {
        let Some(at) = self.split.iter().position(|(held, _)| *held == packet) else {
            return true;
        };
        self.split[at].1 -= 1;
        let last = self.split[at].1 == 0;
        if last {
            self.split.swap_remove(at);
        }
        last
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
enum Woken<const PACKET: usize> {
    Packet(Result<Framed, MqttError>),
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
    reader: &mut Reader<PACKET>,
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
        if packets == PACKETS_IN_A_ROW {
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
    reader: &mut Reader<PACKET>,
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
    reader: &mut Reader<PACKET>,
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
    // The reader hands its buffer on only when it has another to read into.
    let mut spare = link.free_buffer();
    if spare.is_none() {
        // The handlers of this executor have not run since the packets before this one arrived:
        // they get their turn before anything is dropped. Without it quick handlers lose every
        // `QoS` 0 delivery of a burst that does not fit the buffers.
        yield_now().await;
        spare = link.free_buffer();
    }
    if spare.is_none() {
        let reached = reader.buffer.as_ref().map(|waiting| {
            link.table.lock(|table| {
                table
                    .borrow()
                    .reached(&waiting.identifiers, waiting.topic())
            })
        });
        if qos == Qos::AtMostOnce {
            // One nobody takes needs no buffer and counts for nobody.
            if let Some(Some(target)) = reached {
                let bytes = reader
                    .buffer
                    .as_ref()
                    .map_or(0, |held| held.payload().len());
                count_drop(link, state, target, bytes);
            }
            reader.consume();
            return Ok(());
        }
        if let Some((subscription, bytes)) = link.evict_qos0() {
            count_drop(link, state, subscription, bytes);
            spare = link.free_buffer();
        }
    }
    let Some(spare) = spare else {
        // The handlers hold at most their share of `QoS` 0, and the server at most the receive
        // maximum: one of the two counts is broken.
        return Err(over_the_maximum::<MESSAGES>());
    };
    match reader.swap(spare) {
        Some(delivery) => route(link, state, delivery),
        None => Ok(()),
    }
}

/// The error of a session whose server sent more `QoS` 1 and 2 messages than it was allowed.
const fn over_the_maximum<const MESSAGES: usize>() -> MqttError {
    MqttError::ReceiveMaximumExceeded {
        maximum: shares(MESSAGES).server,
    }
}

/// Routes `delivery` to the subscriptions it was sent for, which read one buffer.
fn route<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    delivery: Delivery<PACKET>,
) -> Result<(), MqttError> {
    let (qos, packet) = (delivery.qos, delivery.packet);
    if qos == Qos::ExactlyOnce {
        state.set_stage(packet, Stage::Delivered);
    }
    let mut targets = FixedVec::<usize, SUBSCRIPTIONS>::new();
    link.table.lock(|table| {
        let mut table = table.borrow_mut();
        table.reach(&delivery.identifiers, delivery.topic(), |member, _| {
            let _ = targets.push(member);
        });
        let Some((&first, rest)) = targets.split_first() else {
            // A `QoS` 0 delivery nobody takes is gone, as at-most-once allows; an acknowledged
            // one waits for its subscription. It is held under the lock that found no route, so
            // a subscription that joins finds it.
            if qos != Qos::AtMostOnce && !table.hold(delivery) {
                return Err(over_the_maximum::<MESSAGES>());
            }
            return Ok(());
        };
        if !rest.is_empty() {
            share(link, state, &mut table, rest, &delivery)?;
        }
        table.push(first, delivery);
        Ok(())
    })
}

/// Gives each further subscription of a shared packet its own read of the buffer, and notes how
/// many settlements the server's acknowledgement waits for.
#[inline(never)]
fn share<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    table: &mut Table<MESSAGES, PACKET, SUBSCRIPTIONS>,
    rest: &[usize],
    delivery: &Delivery<PACKET>,
) -> Result<(), MqttError> {
    if delivery.qos != Qos::AtMostOnce {
        let parts = u16::try_from(rest.len() + 1).unwrap_or(u16::MAX);
        if state.split.push((delivery.packet, parts)).is_err() {
            return Err(over_the_maximum::<MESSAGES>());
        }
    }
    let lock = link.lock_of(delivery);
    for &target in rest {
        let Some(read) = lock.try_read() else {
            unreachable!("a buffer that is read takes another read");
        };
        table.push(target, read);
    }
    Ok(())
}

/// Counts a `QoS` 0 delivery of `bytes` dropped from `subscription`. The first drop of the
/// session is said at once, and the sum each time it has doubled.
#[inline(never)]
fn count_drop<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>(
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    state: &mut State<MESSAGES, PACKET, SUBSCRIPTIONS>,
    subscription: usize,
    bytes: usize,
) {
    let first = state.drops.count();
    // The line of the first stands for the sum of one.
    let due = state.drops.due();
    if first {
        let filter = link.table.lock(|table| table.borrow().filter(subscription));
        warn!(
            target: "ruststream::rust_mqtt",
            filter = %filter.as_str(),
            bytes = bytes,
            messages = MESSAGES,
            "every receive buffer is held: QoS 0 deliveries are dropped; MESSAGES of `MqttState` sets how many there are"
        );
    } else {
        Drops::report(due);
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
            if session == link.session() && state.settles(packet) {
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
