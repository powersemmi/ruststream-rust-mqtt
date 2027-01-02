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

use embassy_futures::select::{Either3, Either4, select3, select4};
use embassy_futures::yield_now;
use embedded_io_async::{Read, Write};
use rust_mqtt::buffer::AllocBuffer;
use rust_mqtt::client::event::{Event, Publish};
use rust_mqtt::client::options::{
    AckOptions, ConnectOptions, DisconnectOptions, PublicationOptions, SubscriptionOptions,
    TopicReference,
};
use rust_mqtt::client::{Client, MqttError as ClientError};
use rust_mqtt::config::{KeepAlive, SessionExpiryInterval};
use rust_mqtt::session::LocalPublishState;
use rust_mqtt::types::{
    IdentifiedQoS, MqttBinary, MqttString, MqttStringPair, PacketIdentifier, ReasonCode,
    TopicFilter, TopicName, VarByteInt,
};
use ruststream::HeaderMap;
use ruststream::diagnostics::warn;

use crate::heap::error::MqttError;
use crate::heap::link::{Command, Link, Phase, Shared, Staged, SubscribeRequest};
use crate::heap::message::{Acker, Body, MqttMessage};
use crate::heap::queue::Queue;
use crate::network::Network;
use crate::qos::Qos;
use crate::topic::is_mqtt_text;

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

/// Whether the session goes on after a step.
enum Step {
    Continue,
    Stop,
}

/// What the runner keeps between the steps of one session.
struct State<'net> {
    /// Subscribes the server has not answered yet.
    pending: Vec<Pending<'net>>,
    /// Deliveries routed to a full queue, oldest first. Unless an answer is awaited, the runner
    /// reads nothing more until they are in.
    parked: Vec<Parked>,
    /// A publish is waiting for the server to free a place for it.
    publishing: bool,
    /// The `QoS` 0 deliveries dropped since the session began.
    drops: Drops,
    /// The delivery just routed found a full queue.
    held_back: bool,
    /// The number of the last delivery that went to several subscriptions.
    fans: u32,
    /// `QoS` 1 and 2 deliveries no subscription takes yet: a persistent session's server sends
    /// what it kept right after the CONNACK, before the app opens its subscriptions again. They
    /// wait, unacknowledged, for the subscription that takes them; the server's receive maximum
    /// bounds how many there are.
    held: Vec<MqttMessage>,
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

    /// What the session waits for besides packets and commands: an overdue SUBACK, or room for
    /// a delivery set aside.
    fn poll_due(&mut self, cx: &mut Context<'_>) -> Poll<Due> {
        if let Poll::Ready(at) = self.poll_overdue(cx) {
            return Poll::Ready(Due::Overdue(at));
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
        self.publishing || !self.pending.is_empty()
    }

    /// Closes the count of dropped deliveries once no answer is awaited.
    fn end_wait(&mut self) {
        if !self.awaited() {
            let due = self.drops.due();
            Drops::report(due);
        }
    }
}

/// A delivery whose queue had no room for it.
struct Parked {
    message: MqttMessage,
    queue: Shared<Queue>,
    fan: Option<Fan>,
}

/// The part a set-aside delivery has in one that went to several subscriptions and is to be
/// acknowledged: a copy, or the one that owns the acknowledgement. Both carry its number.
#[derive(Clone, Copy)]
enum Fan {
    Copy(u32),
    Owner(u32),
}

/// The `QoS` 0 deliveries dropped since the session began. The first is reported at once; the
/// sum when a wait ends, after the first time only once it has doubled, and when the session ends.
#[derive(Default)]
struct Drops {
    total: usize,
    reported: usize,
}

impl Drops {
    fn count(&mut self, queue: &Queue) {
        if self.total == 0 {
            warn!(
                target: "ruststream::rust_mqtt",
                filter = %queue.filter(),
                size = queue.capacity(),
                "an MQTT subscription is full while the server's answer is awaited: QoS 0 deliveries are dropped; `.buffer(..)` of the subscription sets how many it holds"
            );
        }
        self.total = self.total.saturating_add(1);
    }

    /// The sum to report at the end of a wait, if it is due.
    fn due(&mut self) -> Option<usize> {
        let due = self.total > 0 && self.total >= self.reported.saturating_mul(2);
        due.then(|| {
            self.reported = self.total;
            self.total
        })
    }

    /// The sum to report at the end of the session, if the last report fell short of it.
    fn rest(&mut self) -> Option<usize> {
        let rest = self.total > self.reported;
        rest.then(|| {
            self.reported = self.total;
            self.total
        })
    }

    fn report(sum: Option<usize>) {
        if let Some(dropped) = sum {
            warn!(
                target: "ruststream::rust_mqtt",
                dropped,
                "the MQTT runner has dropped QoS 0 deliveries while it waited for the server, since the session began"
            );
        }
    }
}

impl Drop for Drops {
    fn drop(&mut self) {
        let rest = self.rest();
        Self::report(rest);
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
        publishing: false,
        drops: Drops::default(),
        held_back: false,
        fans: 0,
        held: Vec::new(),
    };
    let ended = drive::<N, _>(link, client, &mut state, keep_alive).await;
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
    /// A delivery set aside has room in its queue.
    Room,
}

/// Serves packets, commands and timers until a shutdown or a failure.
async fn drive<'net, N: Network + 'net, Stream: Read + Write>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'net>,
    keep_alive: Duration,
) -> Result<(), MqttError> {
    let rearm = || ping_after::<N>(keep_alive);
    let mut ping = pin!(rearm());
    loop {
        if !state.parked.is_empty() {
            unpark(&mut state.parked);
        }
        let read = state.parked.is_empty() || state.awaited();
        let next_header = async {
            if read {
                client.poll_header().await
            } else {
                pending().await
            }
        };
        // The deadlines come first: a socket that always has a packet must not outlast them.
        let step = match select4(
            poll_fn(|cx| state.poll_due(cx)),
            next_header,
            link.commands.receive(),
            ping.as_mut(),
        )
        .await
        {
            // The next turn moves what has room now.
            Either4::First(Due::Room) => Step::Continue,
            Either4::First(Due::Overdue(at)) => return Err(state.give_up(at, keep_alive)),
            Either4::Second(header) => {
                let header = header.map_err(lost)?;
                let event = client.poll_body(header).await.map_err(lost)?;
                on_event(link, client, state, event).await?
            }
            // A publish may be held back and write nothing, so it restarts the timer itself.
            Either4::Third(Command::Publish(index)) => {
                publish_staged::<N, _, _>(
                    link,
                    client,
                    state,
                    index,
                    keep_alive,
                    ping.as_mut(),
                    &rearm,
                )
                .await?;
                Step::Continue
            }
            Either4::Third(command) => {
                ping.set(rearm());
                on_command::<N, _>(link, client, state, keep_alive, command).await?
            }
            Either4::Fourth(()) => {
                client.ping().await.map_err(lost)?;
                ping.set(rearm());
                Step::Continue
            }
        };
        if matches!(step, Step::Stop) {
            return Ok(());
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

/// Ready once the queue of a delivery that may move has room.
fn poll_room(parked: &[Parked], cx: &Context<'_>) -> Poll<()> {
    for (at, entry) in parked.iter().enumerate() {
        if may_move(parked, at) && entry.queue.poll_room(cx).is_ready() {
            return Poll::Ready(());
        }
    }
    Poll::Pending
}

/// Whether the delivery set aside at `at` may move: none older of its subscription is still
/// aside, and none of the copies made of it. A delivery reaching its handler before its copies
/// have their places would free the server to send another, and the copies would have no bound.
fn may_move(parked: &[Parked], at: usize) -> bool {
    let (ahead, rest) = parked.split_at(at);
    let entry = &rest[0];
    !ahead.iter().any(|older| {
        Shared::ptr_eq(&older.queue, &entry.queue)
            || matches!(
                (older.fan, entry.fan),
                (Some(Fan::Copy(copied)), Some(Fan::Owner(owned))) if copied == owned
            )
    })
}

/// Moves every set-aside delivery that may move into its queue while the queue has room.
fn unpark(parked: &mut Vec<Parked>) {
    let mut at = 0;
    while at < parked.len() {
        if !may_move(parked, at) {
            at += 1;
            continue;
        }
        let Parked {
            message,
            queue,
            fan,
        } = parked.remove(at);
        // A refused delivery stays, and keeps the ones behind it in their places.
        if let Err(message) = queue.push(message) {
            parked.insert(
                at,
                Parked {
                    message,
                    queue,
                    fan,
                },
            );
            at += 1;
        }
    }
}

/// The error a client failure ends the session with.
#[allow(clippy::needless_pass_by_value)] // `map_err` hands the error over by value.
fn lost<const N: usize>(error: ClientError<'_, N>) -> MqttError {
    MqttError::Connection(format!("{error:?}"))
}

/// Answers one packet from the server.
async fn on_event<Stream: Read + Write>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'_>,
    event: Event<'static, SUBSCRIPTION_IDENTIFIERS, USER_PROPERTIES>,
) -> Result<Step, MqttError> {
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
        | Event::PublishRejected(_)
        | Event::PublishAborted(_)
        | Event::PublishAcknowledged(_)
        | Event::PublishReceived(_)
        | Event::PublishComplete(_)
        | Event::Ignored
        | Event::Auth(_) => {}
    }
    Ok(Step::Continue)
}

/// Routes a PUBLISH to the subscriptions it was sent for.
async fn deliver<Stream: Read + Write>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'_>,
    publish: Publish<'static, SUBSCRIPTION_IDENTIFIERS, USER_PROPERTIES>,
) -> Result<(), MqttError> {
    let Publish {
        identified_qos,
        topic,
        content_type,
        response_topic,
        correlation_data,
        user_properties,
        subscription_identifiers,
        message,
        ..
    } = publish;
    let (qos, packet) = match identified_qos {
        IdentifiedQoS::AtMostOnce => (Qos::AtMostOnce, None),
        IdentifiedQoS::AtLeastOnce(packet) => (Qos::AtLeastOnce, Some(packet)),
        IdentifiedQoS::ExactlyOnce(packet) => (Qos::ExactlyOnce, Some(packet)),
    };
    // The session announces no incoming topic alias, so every PUBLISH names its topic.
    let topic = match topic {
        TopicReference::Name(topic) | TopicReference::Mapping(topic, _) => topic,
        TopicReference::Alias(_) => {
            return acknowledge_unrouted(client, qos, packet).await;
        }
    };
    let mut identifiers = heapless::Vec::<u32, SUBSCRIPTION_IDENTIFIERS>::new();
    for identifier in &subscription_identifiers {
        let _ = identifiers.push(identifier.value());
    }
    let headers = headers_of(
        &user_properties,
        content_type.as_ref(),
        response_topic.as_ref(),
        correlation_data.as_ref(),
    );

    let mut targets = heapless::Vec::<Shared<Queue>, SUBSCRIPTION_IDENTIFIERS>::new();
    link.routes.lock(|routes| {
        routes
            .borrow_mut()
            .reach(&identifiers, topic.as_ref().as_str(), |_, queue| {
                let _ = targets.push(Shared::clone(queue));
            });
    });
    let Some((owner, others)) = targets.split_first() else {
        // A `QoS` 0 delivery nobody takes is gone, as at-most-once allows; an acknowledged one
        // waits for its subscription.
        if let Some(packet) = packet {
            state.held.push(MqttMessage::new(
                Body::Wire {
                    topic,
                    payload: message,
                },
                headers,
                qos,
                Some(Acker::Wire {
                    link: Shared::clone(link),
                    packet,
                }),
            ));
        }
        return Ok(());
    };
    // A packet that names several subscriptions was sent once for all of them: every other one
    // receives a copy that settles nothing, and the first owns the acknowledgement.
    let parked = state.parked.len();
    let fan = packet.filter(|_| !others.is_empty()).map(|_| {
        state.fans = state.fans.wrapping_add(1);
        state.fans
    });
    for queue in others {
        let copy = MqttMessage::new(
            Body::Wire {
                topic: TopicName::new(
                    MqttString::try_from(String::from(topic.as_ref().as_str()))
                        .expect("a topic the client received is a valid string"),
                )
                .expect("a topic the client received is a topic"),
                payload: rust_mqtt::Bytes::Owned(Box::from(&*message)),
            },
            headers.clone(),
            qos,
            None,
        );
        place(state, queue, copy, fan.map(Fan::Copy));
    }
    let delivery = MqttMessage::new(
        Body::Wire {
            topic,
            payload: message,
        },
        headers,
        qos,
        packet.map(|packet| Acker::Wire {
            link: Shared::clone(link),
            packet,
        }),
    );
    place_owner(state, owner, delivery, fan, parked);
    Ok(())
}

/// Places the delivery that owns the acknowledgement, after its copies: `before` is how many
/// deliveries were set aside when the first copy was placed, `fan` the number the copies carry.
#[inline]
fn place_owner(
    state: &mut State<'_>,
    queue: &Shared<Queue>,
    delivery: MqttMessage,
    fan: Option<u32>,
    before: usize,
) {
    // The copies are in their places before the delivery that holds the server back is in its own.
    match fan {
        Some(fan) if state.parked.len() > before => {
            state.held_back = true;
            state.parked.push(Parked {
                message: delivery,
                queue: Shared::clone(queue),
                fan: Some(Fan::Owner(fan)),
            });
        }
        _ => place(state, queue, delivery, None),
    }
}

/// Hands the held deliveries a new subscription's filter matches to that subscription.
fn release_held(link: &Shared<Link>, state: &mut State<'_>, request: &SubscribeRequest) {
    if state.held.is_empty() {
        return;
    }
    let filter = crate::heap::routes::plain_filter(&request.wire_filter);
    let held = mem::take(&mut state.held);
    for message in held {
        if !crate::topic::matches(message.topic(), filter) {
            state.held.push(message);
            continue;
        }
        let mut target = None;
        link.routes.lock(|routes| {
            routes
                .borrow_mut()
                .reach(&[request.identifier], message.topic(), |_, queue| {
                    target = Some(Shared::clone(queue));
                });
        });
        match target {
            Some(queue) => place(state, &queue, message, None),
            None => state.held.push(message),
        }
    }
}

/// Pushes a delivery into its queue. One that does not fit, or would pass an older one set
/// aside, is set aside too; a `QoS` 0 one is dropped instead while an answer is awaited.
#[inline]
fn place(state: &mut State<'_>, queue: &Shared<Queue>, message: MqttMessage, fan: Option<Fan>) {
    let behind = state
        .parked
        .iter()
        .any(|older| Shared::ptr_eq(&older.queue, queue));
    // No `Option` in between: the delivery is moved as few times as the queue allows.
    let message = if behind {
        message
    } else {
        match queue.push(message) {
            Ok(()) => return,
            Err(refused) => refused,
        }
    };
    state.held_back = true;
    if message.qos() == Qos::AtMostOnce && state.awaited() {
        state.drops.count(queue);
    } else {
        state.parked.push(Parked {
            message,
            queue: Shared::clone(queue),
            fan,
        });
    }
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

/// Carries out one command of a handle.
async fn on_command<'net, N: Network + 'net, Stream: Read + Write>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'net>,
    keep_alive: Duration,
    command: Command,
) -> Result<Step, MqttError> {
    match command {
        Command::Ack { packet, qos } => acknowledge(client, qos, packet).await?,
        Command::Publish(_) => unreachable!("the loop sends publishes itself"),
        Command::Subscribe(request) => {
            let filter = MqttString::from_str(&request.wire_filter)
                .ok()
                .and_then(TopicFilter::new);
            let Some(filter) = filter else {
                request.done.signal(Err(MqttError::Subscribe {
                    filter: request.wire_filter.clone(),
                    reason: "not a filter the client sends".to_string(),
                }));
                return Ok(Step::Continue);
            };
            let identifier = VarByteInt::new(request.identifier).ok_or_else(|| {
                MqttError::Invalid("the subscription identifiers ran out".to_string())
            })?;
            let options = SubscriptionOptions::new()
                .qos(request.qos.to_client())
                .subscription_identifier(identifier);
            match client.subscribe(filter, &options).await {
                Ok(packet) => {
                    release_held(link, state, &request);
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
        }
        Command::Shutdown => return Ok(Step::Stop),
    }
    Ok(Step::Continue)
}

/// Sends the publish staged in slot `index` and answers it. While the server's receive maximum
/// holds it back the runner reads, pings and watches the deadlines here.
async fn publish_staged<N: Network, Stream: Read + Write, Ping: Future<Output = ()>>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'_>,
    index: usize,
    keep_alive: Duration,
    mut ping: Pin<&mut Ping>,
    rearm: &impl Fn() -> Ping,
) -> Result<(), MqttError> {
    let slot = &link.slots[index];
    // The staged buffers move out for the send and back after it, so they keep their capacity.
    let staged = slot
        .staged
        .lock(|staged| mem::take(&mut *staged.borrow_mut()));
    // Counts from the start of the wait, and anew from every acknowledgement.
    let mut deadline = pin!(None);
    let (answer, ended) = loop {
        match send(client, &staged).await {
            // The server's receive maximum is full: the runner reads acknowledgements until it
            // frees a place, then sends.
            Err(Refusal::Quota) => {
                if !state.publishing && !keep_alive.is_zero() {
                    deadline.set(Some(N::sleep(keep_alive)));
                }
                state.publishing = true;
                let overdue = poll_fn(|cx| {
                    if let Poll::Ready(at) = state.poll_overdue(cx) {
                        return Poll::Ready(Some(at));
                    }
                    deadline
                        .as_mut()
                        .as_pin_mut()
                        .map_or(Poll::Pending, |deadline| deadline.poll(cx).map(|()| None))
                });
                let failed = match select3(overdue, ping.as_mut(), client.poll_header()).await {
                    Either3::First(Some(at)) => Err(state.give_up(at, keep_alive)),
                    Either3::First(None) => Err(MqttError::NoAnswer {
                        awaited: "acknowledgement of an earlier publish".to_string(),
                        waited: keep_alive,
                    }),
                    Either3::Second(()) => {
                        ping.set(rearm());
                        client.ping().await.map_err(lost)
                    }
                    Either3::Third(header) => match header.map_err(lost) {
                        Ok(header) => match client.poll_body(header).await.map_err(lost) {
                            Ok(event) => {
                                if frees_a_place(&event) && !keep_alive.is_zero() {
                                    deadline.set(Some(N::sleep(keep_alive)));
                                }
                                on_event(link, client, state, event).await.map(drop)
                            }
                            Err(error) => Err(error),
                        },
                        Err(error) => Err(error),
                    },
                };
                // Nothing of this publish was written.
                if let Err(error) = failed {
                    let refused = MqttError::NotSent {
                        topic: staged.topic.clone(),
                        reason: error.to_string(),
                    };
                    break (Err(refused), Err(error));
                }
            }
            Err(Refusal::Message(error)) => break (Err(error), Ok(())),
            Err(Refusal::Write(failure)) => {
                let unknown = MqttError::Connection(format!(
                    "the publish to {:?} was being written, so whether the server has it is \
                     unknown: {failure}",
                    staged.topic
                ));
                break (Err(unknown), Err(MqttError::Connection(failure)));
            }
            Err(Refusal::Session(error)) => break (Err(error.clone()), Err(error)),
            Ok(()) => {
                ping.set(rearm());
                break (Ok(()), Ok(()));
            }
        }
    };
    state.publishing = false;
    state.end_wait();
    slot.staged.lock(|slot| *slot.borrow_mut() = staged);
    slot.done.signal(answer);
    ended
}

/// Whether a packet acknowledges a publish of this client.
const fn frees_a_place(event: &Event<'_, SUBSCRIPTION_IDENTIFIERS, USER_PROPERTIES>) -> bool {
    matches!(
        event,
        Event::PublishAcknowledged(_)
            | Event::PublishReceived(_)
            | Event::PublishComplete(_)
            | Event::PublishRejected(_)
    )
}

/// Why a send did not go out.
enum Refusal {
    /// The server's receive maximum is full for now.
    Quota,
    /// This message cannot be sent; the session goes on.
    Message(MqttError),
    /// The connection failed while the message was being written.
    Write(String),
    /// The session failed.
    Session(MqttError),
}

/// Sends one staged publish.
async fn send<Stream: Read + Write>(
    client: &mut Session<Stream>,
    staged: &Staged,
) -> Result<(), Refusal> {
    let refused = |reason: String| {
        Refusal::Message(MqttError::Publish {
            topic: staged.topic.clone(),
            reason,
        })
    };
    let topic = MqttString::from_str(&staged.topic)
        .ok()
        .and_then(TopicName::new)
        .ok_or_else(|| refused("not a topic the client sends".to_string()))?;
    let mut options =
        PublicationOptions::new(TopicReference::Name(topic)).qos(staged.qos.to_client());
    if staged.retain {
        options = options.retain();
    }
    let mut properties = heapless::Vec::<MqttStringPair<'_>, USER_PROPERTIES>::new();
    for (name, value) in staged.headers.iter() {
        if name == "correlation-id" {
            let data = MqttBinary::from_slice(value)
                .map_err(|_| refused("the correlation-id header is too long".to_string()))?;
            options = options.correlation_data(data);
            continue;
        }
        let text = core::str::from_utf8(value)
            .ok()
            .filter(|text| is_mqtt_text(name) && is_mqtt_text(text))
            .ok_or_else(|| {
                refused(format!(
                    "header {name:?} is not text an MQTT property carries: its name and value \
                     must be UTF-8 with no control character"
                ))
            })?;
        let text = MqttString::from_str(text)
            .map_err(|_| refused(format!("header {name:?} is too long")))?;
        match name {
            "content-type" => {
                options = options
                    .payload_format_indicator(is_text_media_type(text.as_str()))
                    .content_type(text);
            }
            "reply-to" => {
                let topic = TopicName::new(text)
                    .ok_or_else(|| refused("the reply-to header is not a topic".to_string()))?;
                options = options.response_topic(topic);
            }
            other => {
                let name = MqttString::from_str(other)
                    .map_err(|_| refused(format!("header {other:?} is too long")))?;
                properties
                    .push(MqttStringPair::new(name, text))
                    .map_err(|_| {
                        refused(format!(
                            "a publish carries at most {USER_PROPERTIES} user properties"
                        ))
                    })?;
            }
        }
    }
    options = options.user_properties(&properties);
    match client
        .publish(&options, rust_mqtt::Bytes::Borrowed(&staged.payload))
        .await
    {
        Ok(_) => Ok(()),
        Err(ClientError::SendQuotaExceeded) => Err(Refusal::Quota),
        Err(
            error @ (ClientError::ServerMaximumPacketSizeExceeded
            | ClientError::PacketMaximumLengthExceeded),
        ) => Err(refused(format!("{error:?}"))),
        Err(error @ ClientError::Network(_)) => Err(Refusal::Write(format!("{error:?}"))),
        Err(error) => Err(Refusal::Session(lost(error))),
    }
}

/// Whether a content type names text, which sets the payload format indicator.
fn is_text_media_type(content_type: &str) -> bool {
    let media = content_type.split(';').next().unwrap_or_default().trim();
    let lower = |prefix: &str| {
        media.len() >= prefix.len() && media[..prefix.len()].eq_ignore_ascii_case(prefix)
    };
    lower("text/")
        || media.eq_ignore_ascii_case("application/json")
        || media.to_ascii_lowercase().ends_with("+json")
}

/// The headers a delivery carries: its user properties, and the properties that have a header
/// of their own.
fn headers_of(
    user_properties: &[MqttStringPair<'_>],
    content_type: Option<&MqttString<'_>>,
    response_topic: Option<&TopicName<'_>>,
    correlation_data: Option<&MqttBinary<'_>>,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for pair in user_properties {
        headers.insert(
            pair.name.as_str().to_string(),
            ruststream::Bytes::copy_from_slice(pair.value.as_str().as_bytes()),
        );
    }
    if let Some(content_type) = content_type {
        headers.insert(
            "content-type",
            ruststream::Bytes::copy_from_slice(content_type.as_str().as_bytes()),
        );
    }
    if let Some(response_topic) = response_topic {
        headers.insert(
            "reply-to",
            ruststream::Bytes::copy_from_slice(response_topic.as_ref().as_str().as_bytes()),
        );
    }
    if let Some(correlation) = correlation_data {
        headers.insert(
            "correlation-id",
            ruststream::Bytes::copy_from_slice(correlation.as_bytes()),
        );
    }
    headers
}

#[cfg(test)]
mod tests {
    use ruststream::IncomingMessage;

    use super::*;

    fn state() -> State<'static> {
        State {
            pending: Vec::new(),
            parked: Vec::new(),
            publishing: false,
            drops: Drops::default(),
            held_back: false,
            fans: 0,
            held: Vec::new(),
        }
    }

    /// A queue with room for one delivery.
    fn queue(filter: &str) -> Shared<Queue> {
        Shared::new(Queue::new(filter, 1))
    }

    fn delivery(payload: &'static str, qos: Qos) -> MqttMessage {
        let topic = MqttString::from_str("t").ok().and_then(TopicName::new);
        MqttMessage::new(
            Body::Wire {
                topic: topic.expect("a topic"),
                payload: rust_mqtt::Bytes::Borrowed(payload.as_bytes()),
            },
            HeaderMap::new(),
            qos,
            None,
        )
    }

    fn taken(queue: &Queue) -> Option<String> {
        queue
            .try_next()
            .map(|message| String::from_utf8_lossy(message.payload()).into_owned())
    }

    #[test]
    fn a_new_delivery_does_not_pass_one_set_aside() {
        let (mut state, queue) = (state(), queue("a"));
        place(&mut state, &queue, delivery("1", Qos::AtLeastOnce), None);
        place(&mut state, &queue, delivery("2", Qos::AtLeastOnce), None);
        assert_eq!(taken(&queue).as_deref(), Some("1"));
        // The queue has room, and the second delivery has not moved into it yet.
        place(&mut state, &queue, delivery("3", Qos::AtLeastOnce), None);
        unpark(&mut state.parked);
        assert_eq!(taken(&queue).as_deref(), Some("2"));
        unpark(&mut state.parked);
        assert_eq!(taken(&queue).as_deref(), Some("3"));
    }

    #[test]
    fn a_full_queue_does_not_hold_back_another() {
        let mut state = state();
        let (full, freed) = (queue("full"), queue("freed"));
        for queue in [&full, &freed] {
            place(&mut state, queue, delivery("1", Qos::AtLeastOnce), None);
            place(&mut state, queue, delivery("2", Qos::AtLeastOnce), None);
        }
        assert_eq!(taken(&freed).as_deref(), Some("1"));
        unpark(&mut state.parked);
        assert_eq!(taken(&freed).as_deref(), Some("2"));
        assert_eq!(state.parked.len(), 1);
    }

    #[test]
    fn the_owner_of_an_acknowledgement_moves_after_its_copies() {
        let mut state = state();
        let (owner, copied) = (queue("owner"), queue("copied"));
        place(
            &mut state,
            &copied,
            delivery("older", Qos::AtLeastOnce),
            None,
        );
        place(
            &mut state,
            &copied,
            delivery("copy", Qos::AtLeastOnce),
            Some(Fan::Copy(1)),
        );
        place_owner(
            &mut state,
            &owner,
            delivery("owner", Qos::AtLeastOnce),
            Some(1),
            0,
        );
        unpark(&mut state.parked);
        assert_eq!(taken(&owner), None);
        assert_eq!(taken(&copied).as_deref(), Some("older"));
        unpark(&mut state.parked);
        assert_eq!(taken(&copied).as_deref(), Some("copy"));
        assert_eq!(taken(&owner).as_deref(), Some("owner"));
    }

    #[test]
    fn a_qos_0_delivery_is_dropped_only_while_an_answer_is_awaited() {
        let (mut state, queue) = (state(), queue("a"));
        place(&mut state, &queue, delivery("1", Qos::AtMostOnce), None);
        place(&mut state, &queue, delivery("2", Qos::AtMostOnce), None);
        assert_eq!((state.parked.len(), state.drops.total), (1, 0));
        state.publishing = true;
        place(&mut state, &queue, delivery("3", Qos::AtMostOnce), None);
        assert_eq!((state.parked.len(), state.drops.total), (1, 1));
    }

    #[test]
    fn the_sum_of_dropped_deliveries_is_reported_again_once_it_has_doubled() {
        let queue = queue("a");
        let mut drops = Drops::default();
        assert_eq!(drops.due(), None);
        let mut reports = Vec::new();
        for _ in 0..10 {
            drops.count(&queue);
            reports.extend(drops.due());
        }
        assert_eq!(reports, [1, 2, 4, 8]);
        assert_eq!(drops.rest(), Some(10));
        assert_eq!(drops.rest(), None);
    }

    #[test]
    fn a_textual_content_type_sets_the_payload_format_indicator() {
        assert!(is_text_media_type("application/json"));
        assert!(is_text_media_type("text/plain; charset=utf-8"));
        assert!(is_text_media_type("application/vnd.api+json"));
        assert!(!is_text_media_type("application/octet-stream"));
    }

    #[test]
    fn a_keep_alive_of_zero_turns_pings_off() {
        assert_eq!(keep_alive(Duration::ZERO), KeepAlive::Infinite);
        assert_eq!(
            keep_alive(Duration::from_secs(30)),
            KeepAlive::Seconds(NonZero::new(30).expect("thirty is not zero"))
        );
    }
}
