//! [`MqttRunner`], the task that owns a broker's connection, and the [`Network`] it runs over.
//!
//! The runner is the only code that touches the client. It waits for the app to connect the
//! broker, opens the connection, and then serves one loop: packets from the server, commands from
//! the broker's handles, and the keep-alive timer. Each of them is a step that completes without
//! waiting on the others, so a handler's acknowledgement never waits behind a read.
//!
//! A full queue of one subscription stops the reading, which holds the server back. While an
//! answer of the server is awaited (a SUBACK, or the acknowledgement that frees a place for a
//! publish) the runner reads on: what does not fit is set aside at `QoS` 1 and 2, where the
//! receive maximum bounds it, and dropped at `QoS` 0. After each of these the runner yields, so
//! the executor's other tasks run while the socket always has a packet to read.
//!
//! An answer may never come: a server whose queue to the client is full drops it. So each wait
//! is limited to the keep-alive interval, and past it the session ends. A SUBACK counts from its
//! SUBSCRIBE; a publish held back counts anew from every acknowledgement that arrives.

mod delivery;
mod publish;

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::fmt;
use core::future::{pending, poll_fn};
use core::mem;
use core::num::NonZero;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use core::time::Duration;

use embassy_futures::select::{Either4, select4};
use embassy_futures::yield_now;
use embedded_io_async::{Read, Write};
use rust_mqtt::buffer::AllocBuffer;
use rust_mqtt::client::event::Event;
use rust_mqtt::client::options::{
    AckOptions, ConnectOptions, DisconnectOptions, SubscriptionOptions,
};
use rust_mqtt::client::{Client, MqttError as ClientError};
use rust_mqtt::config::{KeepAlive, SessionExpiryInterval};
use rust_mqtt::session::LocalPublishState;
use rust_mqtt::types::{
    MqttBinary, MqttString, PacketIdentifier, ReasonCode, TopicFilter, VarByteInt,
};
use ruststream::diagnostics::warn;

use self::delivery::{Parked, deliver, poll_room, unpark};
use self::publish::{HeldPublish, try_publish};
use crate::drops::Drops;
use crate::heap::error::MqttError;
use crate::heap::link::{Command, Link, Phase, SHUTTING_DOWN, Shared, SubscribeRequest};
use crate::network::Network;
use crate::qos::Qos;

/// How many subscribes wait for the server's answer at once.
const SUBSCRIBE_MAXIMUM: usize = 8;
/// How many `QoS` 1 and 2 deliveries the server may have in flight to this client: the receive
/// maximum the session announces.
const RECEIVE_MAXIMUM: usize = 32;
/// How many `QoS` 1 and 2 publishes of this client may wait for the server's acknowledgement.
const SEND_MAXIMUM: usize = 32;
/// How many subscription identifiers one packet may name.
const SUBSCRIPTION_IDENTIFIERS: usize = 4;
/// How many user properties a packet carries, in either direction.
const USER_PROPERTIES: usize = 16;
/// How many packets are read before a turn looks at the commands and the ping timer first: a
/// socket that always has a packet would keep both waiting for as long as it does.
const PACKETS_IN_A_ROW: u32 = 32;

/// The client the runner drives over a network's stream.
type Session<Stream> = Client<
    'static,
    'static,
    Stream,
    AllocBuffer,
    SUBSCRIBE_MAXIMUM,
    RECEIVE_MAXIMUM,
    SEND_MAXIMUM,
    SUBSCRIPTION_IDENTIFIERS,
    USER_PROPERTIES,
    0,
    0,
>;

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
pub struct MqttRunner {
    link: Shared<Link>,
}

impl fmt::Debug for MqttRunner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttRunner")
            .field("address", &self.link.config.address())
            .finish_non_exhaustive()
    }
}

impl MqttRunner {
    pub(crate) const fn new(link: Shared<Link>) -> Self {
        Self { link }
    }

    /// Serves the broker's connections over `network`, one session after another, for as long as
    /// the task runs.
    pub async fn run<N: Network>(self, mut network: N) -> ! {
        loop {
            self.link.connect_requested.wait().await;
            let ended = session(&self.link, &mut network).await;
            finish(&self.link, ended.err());
        }
    }
}

/// Ends a session: every handle learns the broker is closed, every waiting command is answered,
/// and the next connect starts from a clean state.
fn finish(link: &Link, error: Option<MqttError>) {
    // The phase is set first: a handle that sends a command after the drain below reads it and
    // stops waiting.
    link.set_phase(Phase::Closed(error.clone()));
    link.close_all(error.as_ref());
    while let Ok(command) = link.commands.try_receive() {
        if let Command::Subscribe(request) = command {
            request.done.signal(Err(MqttError::NotConnected));
        }
    }
    // A connect that never got an answer gets this one.
    link.connected
        .signal(Err(error.unwrap_or(MqttError::NotConnected)));
    link.closed.signal(());
}

/// One session: the connection, the CONNECT handshake, and the serving loop.
async fn session<N: Network>(link: &Shared<Link>, network: &mut N) -> Result<(), MqttError> {
    let config = &link.config;
    let connect_failed = |reason: String| MqttError::Connect {
        address: config.address().to_string(),
        reason,
    };
    let (host, port) = config.endpoint()?;
    let stream = network
        .connect(host, port)
        .await
        .map_err(|error| connect_failed(format!("{error:?}")))?;

    // The client keeps each field it receives in a buffer of its own on the heap, and the
    // provider is a unit type, so it lives for the program without taking any memory.
    let buffer: &'static mut AllocBuffer = Box::leak(Box::new(AllocBuffer));
    let mut client: Session<N::Stream<'_>> = Client::new(buffer);
    // Every handshake waits for the handler's settlement.
    client.ack_manually_when(&|_| true);

    let mut options = ConnectOptions::new()
        .keep_alive(keep_alive(config.keep_alive_interval()))
        .session_expiry_interval(session_expiry(config.session_expiry()));
    if config.starts_clean() {
        options = options.clean_start();
    }
    if let Some((user, password)) = config.credentials_pair() {
        let user = MqttString::from_str(user)
            .map_err(|error| connect_failed(format!("the user name: {error:?}")))?;
        let password = MqttBinary::from_slice(password.as_bytes())
            .map_err(|error| connect_failed(format!("the password: {error:?}")))?;
        options = options.user_name(user).password(password);
    }
    let client_id = config.client_identifier();
    let client_id = if client_id.is_empty() {
        None
    } else {
        Some(
            MqttString::from_str(client_id)
                .map_err(|error| connect_failed(format!("the client identifier: {error:?}")))?,
        )
    };
    client
        .connect(stream, &options, client_id)
        .await
        .map_err(|error| connect_failed(format!("{error:?}")))?;

    link.set_phase(Phase::Open);
    link.connected.signal(Ok(()));
    serve::<N, _>(link, &mut client).await?;
    // The session is over whichever way the DISCONNECT goes; a stream the client gives back
    // drains before the session ends.
    if let Ok(stream) = client.disconnect(&DisconnectOptions::new()).await {
        N::close(stream).await;
    }
    Ok(())
}

/// The keep-alive the session announces.
fn keep_alive(interval: Duration) -> KeepAlive {
    let seconds = u16::try_from(interval.as_secs()).unwrap_or(u16::MAX);
    NonZero::new(seconds).map_or(KeepAlive::Infinite, KeepAlive::Seconds)
}

/// The interval of a keep-alive, zero where there is none.
fn interval(keep_alive: KeepAlive) -> Duration {
    match keep_alive {
        KeepAlive::Infinite => Duration::ZERO,
        KeepAlive::Seconds(seconds) => Duration::from_secs(seconds.get().into()),
    }
}

/// How long the server keeps the session after the connection ends.
fn session_expiry(expiry: Duration) -> SessionExpiryInterval {
    let seconds = u32::try_from(expiry.as_secs()).unwrap_or(u32::MAX);
    if seconds == u32::MAX {
        return SessionExpiryInterval::NeverEnd;
    }
    NonZero::new(seconds).map_or(
        SessionExpiryInterval::EndOnDisconnect,
        SessionExpiryInterval::Seconds,
    )
}

/// What the runner keeps between the steps of one session.
struct State<'net> {
    /// Subscribes the server has not answered yet.
    pending: Vec<Pending<'net>>,
    /// Deliveries routed to a full queue, oldest first. Unless an answer is awaited, the runner
    /// reads nothing more until they are in.
    parked: Vec<Parked>,
    /// The publish taken from its slot and not answered yet: between two turns of the loop, one
    /// the server's receive maximum holds back.
    waiting: Option<HeldPublish>,
    /// The `QoS` 0 deliveries dropped since the session began.
    drops: Drops,
    /// A shutdown was asked for while a publish was held: none is held from now on.
    stopping: bool,
    /// The delivery just routed found a full queue.
    held_back: bool,
    /// The number of the last delivery that went to several subscriptions.
    fans: u32,
    /// The packets that reached several subscriptions and are not acknowledged yet, each with
    /// how many of its parts are still to be settled. The server's receive maximum bounds them;
    /// empty, and without storage, until the first such packet.
    split: Vec<(PacketIdentifier, u8)>,
}

/// A SUBSCRIBE on its way.
struct Pending<'net> {
    packet: PacketIdentifier,
    request: Shared<SubscribeRequest>,
    /// Ready once the SUBACK is overdue; `None` without a keep-alive. Boxed, since each
    /// SUBSCRIBE counts from its own sending and they are sent as the app starts.
    deadline: Option<Pin<Box<dyn Future<Output = ()> + 'net>>>,
}

impl State<'_> {
    /// The SUBSCRIBE whose SUBACK is overdue.
    fn poll_overdue(&mut self, cx: &mut Context<'_>) -> Poll<usize> {
        for (at, pending) in self.pending.iter_mut().enumerate() {
            if let Some(deadline) = &mut pending.deadline
                && deadline.as_mut().poll(cx).is_ready()
            {
                return Poll::Ready(at);
            }
        }
        Poll::Pending
    }

    /// What the session waits for besides packets and commands: an overdue SUBACK, the overdue
    /// acknowledgement a held publish needs, a shutdown behind that publish, or room for a
    /// delivery set aside.
    fn poll_due<Deadline: Future<Output = ()>>(
        &mut self,
        cx: &mut Context<'_>,
        link: &Link,
        unacknowledged: Pin<&mut Option<Deadline>>,
    ) -> Poll<Due> {
        if self.waiting.is_some() && (self.stopping || link.stopping.poll_wait(cx).is_ready()) {
            return Poll::Ready(Due::Stop);
        }
        if let Poll::Ready(at) = self.poll_overdue(cx) {
            return Poll::Ready(Due::Overdue(at));
        }
        if let Some(deadline) = unacknowledged.as_pin_mut()
            && deadline.poll(cx).is_ready()
        {
            return Poll::Ready(Due::Unacknowledged);
        }
        if !self.parked.is_empty() && poll_room(&self.parked, cx).is_ready() {
            return Poll::Ready(Due::Room);
        }
        Poll::Pending
    }

    /// Answers the overdue SUBSCRIBE, and gives the error its wait ends the session with.
    fn give_up(&mut self, at: usize, waited: Duration) -> MqttError {
        let request = self.pending.swap_remove(at).request;
        let error = MqttError::NoAnswer {
            awaited: format!("SUBACK for {:?}", request.wire_filter),
            waited,
        };
        request.done.signal(Err(error.clone()));
        error
    }

    /// Answers every SUBSCRIBE still on its way: the session is over.
    fn refuse_pending(&mut self, ended: Option<&MqttError>) {
        let reason = ended.map_or_else(|| MqttError::NotConnected.to_string(), ToString::to_string);
        for pending in self.pending.drain(..) {
            pending.request.done.signal(Err(MqttError::Subscribe {
                filter: pending.request.wire_filter.clone(),
                reason: reason.clone(),
            }));
        }
    }

    /// Whether somebody waits for an answer that only a read can bring.
    const fn awaited(&self) -> bool {
        self.waiting.is_some() || !self.pending.is_empty()
    }

    /// A packet that names several subscriptions was sent once for all of them: each receives a
    /// part, and the server gets its acknowledgement once every one of the `parts` is settled.
    fn expect_parts(&mut self, packet: Option<PacketIdentifier>, parts: usize) {
        if let Some(packet) = packet
            && parts > 1
        {
            let parts = u8::try_from(parts).expect("no more parts than identifiers");
            self.split.push((packet, parts));
        }
    }

    /// Counts one settlement of `packet`. Whether the server may have its acknowledgement: this
    /// was the only delivery of the packet, or the last of its parts.
    fn last_part(&mut self, packet: PacketIdentifier) -> bool {
        let Some(at) = self.split.iter().position(|(split, _)| *split == packet) else {
            return true;
        };
        self.split[at].1 -= 1;
        let last = self.split[at].1 == 0;
        if last {
            self.split.swap_remove(at);
        }
        last
    }

    /// Closes the count of dropped deliveries once no answer is awaited.
    fn end_wait(&mut self) {
        if !self.awaited() {
            let due = self.drops.due();
            Drops::report(due);
        }
    }
}

/// The serving loop of an open session, and what it owes when it ends.
async fn serve<N: Network, Stream: Read + Write>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
) -> Result<(), MqttError> {
    // The server may have named another in its CONNACK, and then it counts the silence by it.
    let keep_alive = interval(client.shared_config().keep_alive);
    let mut state = State {
        pending: Vec::with_capacity(SUBSCRIBE_MAXIMUM),
        parked: Vec::with_capacity(SUBSCRIPTION_IDENTIFIERS),
        waiting: None,
        drops: Drops::new(),
        stopping: false,
        held_back: false,
        fans: 0,
        split: Vec::new(),
    };
    let ended = drive::<N, _>(link, client, &mut state, keep_alive).await;
    // A shutdown refuses the held publish itself, so only a failure leaves one here.
    if let Err(error) = &ended
        && let Some(publish) = state.waiting.take()
    {
        publish.refuse(link, error.to_string());
        state.end_wait();
    }
    report_unacknowledged(client);
    state.refuse_pending(ended.as_ref().err());
    ended
}

/// Says how many publishes the session leaves without the server's acknowledgement. Their
/// publishers were answered when they were written, so nothing else tells of them.
fn report_unacknowledged<Stream: Read + Write>(client: &Session<Stream>) {
    let publishes = &client.session().outbound_publishes;
    let qos1 = publishes
        .iter()
        .filter(|(_, state)| {
            matches!(
                state,
                LocalPublishState::DuePublishAtLeastOnce | LocalPublishState::AwaitAck
            )
        })
        .count();
    if !publishes.is_empty() {
        warn!(
            target: "ruststream::rust_mqtt",
            unacknowledged = publishes.len(),
            qos1,
            qos2 = publishes.len() - qos1,
            "the MQTT session ended with publishes the server has not acknowledged: it may have them"
        );
    }
}

/// What ends a wait besides a packet, a command and the ping timer.
enum Due {
    /// The SUBACK of this pending SUBSCRIBE is overdue.
    Overdue(usize),
    /// The acknowledgement that frees a place for the held publish is overdue.
    Unacknowledged,
    /// A delivery set aside has room in its queue.
    Room,
    /// A shutdown waits behind the held publish.
    Stop,
}

/// Serves packets, commands and timers until a shutdown or a failure.
///
/// A publish the server's receive maximum holds back waits in `state`: the commands behind it are
/// not served, and each acknowledgement that frees a place tries it again. A shutdown refuses it,
/// so that the commands behind it, the shutdown among them, are served.
async fn drive<'net, N: Network + 'net, Stream: Read + Write>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'net>,
    keep_alive: Duration,
) -> Result<(), MqttError> {
    let rearm = || ping_after::<N>(keep_alive);
    let mut ping = pin!(rearm());
    // Of the held publish: counts from the start of its wait, and anew from every acknowledgement.
    let mut unacknowledged = pin!(None);
    let mut packets = 0;
    loop {
        if !state.parked.is_empty() {
            unpark(&mut state.parked);
        }
        let read = state.parked.is_empty() || state.awaited();
        let others_first = packets == PACKETS_IN_A_ROW;
        if others_first {
            packets = 0;
        }
        let next_header = async {
            if read {
                // Not ready on its first poll, so the arms after this one get theirs.
                if others_first {
                    yield_now().await;
                }
                client.poll_header().await
            } else {
                pending().await
            }
        };
        let serving = state.waiting.is_none();
        let next_command = async {
            if serving {
                link.commands.receive().await
            } else {
                pending().await
            }
        };
        // The deadlines come first: a socket that always has a packet must not outlast them.
        match select4(
            poll_fn(|cx| state.poll_due(cx, link, unacknowledged.as_mut())),
            next_header,
            next_command,
            ping.as_mut(),
        )
        .await
        {
            // The next turn moves what has room now.
            Either4::First(Due::Room) => continue,
            Either4::First(Due::Stop) => {
                state.stopping = true;
                if let Some(publish) = state.waiting.take() {
                    publish.refuse(link, SHUTTING_DOWN.to_string());
                }
                unacknowledged.set(None);
                state.end_wait();
                continue;
            }
            Either4::First(Due::Overdue(at)) => return Err(state.give_up(at, keep_alive)),
            Either4::First(Due::Unacknowledged) => {
                return Err(MqttError::NoAnswer {
                    awaited: "acknowledgement of an earlier publish".to_string(),
                    waited: keep_alive,
                });
            }
            Either4::Second(header) => {
                packets += 1;
                let header = header.map_err(lost)?;
                let event = client.poll_body(header).await.map_err(lost)?;
                // Only an acknowledgement that frees a place is a reason to try again.
                if !on_event(link, client, state, event).await? || serving {
                    continue;
                }
            }
            Either4::Third(Command::Publish(index)) => {
                state.waiting = Some(HeldPublish::take(link, index));
            }
            Either4::Third(Command::Ack { packet, qos }) => {
                if state.last_part(packet) {
                    ping.set(rearm());
                    acknowledge(client, qos, packet).await?;
                }
                continue;
            }
            Either4::Third(Command::Subscribe(request)) => {
                ping.set(rearm());
                subscribe::<N, _>(client, state, keep_alive, request).await?;
                continue;
            }
            Either4::Third(Command::Shutdown) => return Ok(()),
            Either4::Fourth(()) => {
                client.ping().await.map_err(lost)?;
                ping.set(rearm());
                continue;
            }
        }
        // A publish may be held back and write nothing, so only a written one restarts the timer.
        if try_publish(link, client, state).await? {
            ping.set(rearm());
        }
        let held = state.waiting.is_some();
        unacknowledged.set((held && !keep_alive.is_zero()).then(|| N::sleep(keep_alive)));
        if !serving && !held {
            state.end_wait();
        }
    }
}

/// The keep-alive timer: due once nothing went out for the interval, never when pings are off.
async fn ping_after<N: Network>(keep_alive: Duration) {
    if keep_alive.is_zero() {
        pending::<()>().await;
    }
    N::sleep(keep_alive).await;
}

/// The error a client failure ends the session with.
#[allow(clippy::needless_pass_by_value)] // `map_err` hands the error over by value.
fn lost<const N: usize>(error: ClientError<'_, N>) -> MqttError {
    MqttError::Connection(format!("{error:?}"))
}

/// Answers one packet from the server. Returns whether it acknowledges a publish of this client.
async fn on_event<Stream: Read + Write>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'_>,
    event: Event<'static, SUBSCRIPTION_IDENTIFIERS, USER_PROPERTIES>,
) -> Result<bool, MqttError> {
    match event {
        Event::Publish(publish) => {
            deliver(link, client, state, publish).await?;
            // While an answer is awaited the reading does not stop, and a socket that always has
            // a packet would keep the executor's other tasks from running.
            if mem::take(&mut state.held_back) && state.awaited() {
                yield_now().await;
            }
        }
        Event::Suback(suback) => {
            if let Some(at) = state
                .pending
                .iter()
                .position(|pending| pending.packet == suback.packet_identifier)
            {
                let request = state.pending.swap_remove(at).request;
                // Before the answer, so the total is logged by the time the subscribe returns.
                state.end_wait();
                let answer = if suback.reason_code.is_success() {
                    Ok(())
                } else {
                    Err(MqttError::Subscribe {
                        filter: request.wire_filter.clone(),
                        reason: format!("the server answered {:?}", suback.reason_code),
                    })
                };
                request.done.signal(answer);
            }
        }
        // The server released a `QoS` 2 delivery the handler has received: the runner completes
        // the handshake.
        Event::PublishReleased(release) => client
            .manual_complete(release.packet_identifier, &AckOptions::new())
            .await
            .map_err(lost)?,
        // A `QoS` 2 delivery the server sends again after the handler received it: the
        // handshake already moved on, so there is nothing new to hand to the handler.
        Event::Duplicate(_)
        | Event::Pingresp
        | Event::Unsuback(_)
        | Event::PublishAborted(_)
        | Event::Ignored
        | Event::Auth(_) => {}
        Event::PublishRejected(_)
        | Event::PublishAcknowledged(_)
        | Event::PublishReceived(_)
        | Event::PublishComplete(_) => return Ok(true),
    }
    Ok(false)
}

/// Acknowledges a delivery no subscription takes, so the server's window does not shrink by it.
async fn acknowledge_unrouted<Stream: Read + Write>(
    client: &mut Session<Stream>,
    qos: Qos,
    packet: Option<PacketIdentifier>,
) -> Result<(), MqttError> {
    match packet {
        Some(packet) => acknowledge(client, qos, packet).await,
        None => Ok(()),
    }
}

/// Sends the acknowledgement a handler's settlement asks for.
async fn acknowledge<Stream: Read + Write>(
    client: &mut Session<Stream>,
    qos: Qos,
    packet: PacketIdentifier,
) -> Result<(), MqttError> {
    let options = AckOptions::new();
    let sent = match qos {
        Qos::AtMostOnce => Ok(()),
        Qos::AtLeastOnce => {
            client
                .manual_acknowledge(packet, ReasonCode::Success, &options)
                .await
        }
        Qos::ExactlyOnce => {
            client
                .manual_receive(packet, ReasonCode::Success, &options)
                .await
        }
    };
    sent.map_err(lost)
}

/// Sends a handle's SUBSCRIBE and starts the wait for its SUBACK.
async fn subscribe<'net, N: Network + 'net, Stream: Read + Write>(
    client: &mut Session<Stream>,
    state: &mut State<'net>,
    keep_alive: Duration,
    request: Shared<SubscribeRequest>,
) -> Result<(), MqttError> {
    let filter = MqttString::from_str(&request.wire_filter)
        .ok()
        .and_then(TopicFilter::new);
    let Some(filter) = filter else {
        request.done.signal(Err(MqttError::Subscribe {
            filter: request.wire_filter.clone(),
            reason: "not a filter the client sends".to_string(),
        }));
        return Ok(());
    };
    let identifier = VarByteInt::new(request.identifier)
        .ok_or_else(|| MqttError::Invalid("the subscription identifiers ran out".to_string()))?;
    let options = SubscriptionOptions::new()
        .qos(request.qos.to_client())
        .subscription_identifier(identifier);
    match client.subscribe(filter, &options).await {
        Ok(packet) => {
            let deadline = (!keep_alive.is_zero()).then(|| {
                Box::pin(N::sleep(keep_alive)) as Pin<Box<dyn Future<Output = ()> + 'net>>
            });
            state.pending.push(Pending {
                packet,
                request,
                deadline,
            });
        }
        Err(error) => request.done.signal(Err(MqttError::Subscribe {
            filter: request.wire_filter.clone(),
            reason: format!("{error:?}"),
        })),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_keep_alive_of_zero_turns_pings_off() {
        assert_eq!(keep_alive(Duration::ZERO), KeepAlive::Infinite);
        assert_eq!(
            keep_alive(Duration::from_secs(30)),
            KeepAlive::Seconds(NonZero::new(30).expect("thirty is not zero"))
        );
    }
}
