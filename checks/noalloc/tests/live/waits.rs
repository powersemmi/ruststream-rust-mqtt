//! The runner when the receive buffers are taken: it reads on, drops `QoS` 0 deliveries that find
//! none, takes the buffer of a queued one for a delivery to be acknowledged, and refuses a server
//! that sends past the receive maximum.
//!
//! The order of the packets is the subject, so the server is the test itself, over a stream in
//! memory.

use core::future::poll_fn;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Poll;

use futures::{StreamExt, poll};
use ruststream::{
    BatchSlot, BatchStream, BatchSubscriber, BatchVec, Broker, ConnectedBroker, IncomingMessage,
    OutgoingMessage, PublishPolicy, Publisher, ReadyHint, Settle, Subscriber, SubscriptionSource,
};
use ruststream_rust_mqtt::{MqttBroker, MqttConfig, MqttError, MqttPublish, MqttTopic, Qos};
use tokio::io::{AsyncWriteExt, duplex};

use crate::support::{Wired, publish_packet, sent, state};

/// How often the two sides are polled before a step that never ends fails the test.
pub(super) const STEPS: usize = 2_000;

/// Polls the runner beside `$future` until the future is ready.
macro_rules! drive {
    ($runner:ident, $future:expr, $what:literal) => {{
        let mut future = pin!($future);
        let mut steps = 0;
        loop {
            assert!(poll!(&mut $runner).is_pending());
            if let Poll::Ready(output) = poll!(&mut future) {
                break output;
            }
            steps += 1;
            assert!(steps < STEPS, $what);
            // The stream in memory spends the task's budget, which only a real yield renews.
            tokio::task::yield_now().await;
        }
    }};
}

/// A broker over memory of the shape `$messages`, its runner, and the server's end of the stream,
/// connected. The CONNACK names the receive maximum `$receive`.
macro_rules! session {
    ($messages:literal, $receive:literal => $runner:ident, $server:ident, $connected:ident) => {
        let (stream, mut $server) = duplex(16 * 1024);
        let config = MqttConfig::new("mqtt://server:1883").client_id("waits");
        let (broker, runner) = MqttBroker::new(state::<$messages, 128, 4>(), config);
        let mut $runner = pin!(runner.run(Wired(Some(stream))));
        $server
            .write_all(&[0x20, 6, 0, 0, 3, 0x21, 0, $receive])
            .await
            .expect("the CONNACK");
        let $connected =
            drive!($runner, broker.connect(), "the broker connects").expect("the broker connects");
        let (kind, _) = sent(&mut $server).await;
        assert_eq!(kind, 0x10, "the CONNECT");
    };
}

/// Opens a subscription on `$topic`, the server granting it.
macro_rules! open {
    ($runner:ident, $server:ident, $connected:ident, $topic:literal, $qos:expr) => {{
        let mut opening = pin!(MqttTopic::new($topic).qos($qos).subscribe(&$connected));
        assert!(poll!(&mut opening).is_pending());
        assert!(poll!(&mut $runner).is_pending());
        drive!($runner, grant(&mut $server, 0), "the SUBSCRIBE arrives");
        drive!($runner, opening, "the subscription opens").expect("the subscription opens")
    }};
}

/// Reads the SUBSCRIBE and answers it with `reason`.
async fn grant(server: &mut tokio::io::DuplexStream, reason: u8) {
    let (kind, body) = sent(server).await;
    assert_eq!(kind, 0x82, "the SUBSCRIBE");
    server
        .write_all(&[0x90, 4, body[0], body[1], 0, reason])
        .await
        .expect("the SUBACK");
}

/// `count` `QoS` 0 deliveries on `topic` for the subscription `identifier`, numbered from `first`.
async fn backlog(
    server: &mut tokio::io::DuplexStream,
    topic: &str,
    identifier: u8,
    first: u8,
    count: u8,
) {
    for number in first..first + count {
        server
            .write_all(&publish_packet(topic, &[identifier], None, &[number]))
            .await
            .expect("a delivery");
    }
}

/// Polls the runner until it has read what was written to it.
macro_rules! settle {
    ($runner:ident) => {
        for _ in 0..64 {
            assert!(poll!(&mut $runner).is_pending());
            tokio::task::yield_now().await;
        }
    };
}

/// The next delivery of the subscription, which the test then holds as a handler would.
macro_rules! take {
    ($runner:ident, $subscriber:ident) => {{
        let mut deliveries = pin!($subscriber.stream());
        drive!($runner, deliveries.next(), "a delivery arrives")
            .expect("the subscription is open")
            .expect("no error")
    }};
}

/// Writes one PUBLISH: `QoS` 0 without a packet identifier, `QoS` 1 with one.
async fn publish(
    server: &mut tokio::io::DuplexStream,
    topic: &str,
    identifiers: &[u8],
    packet: Option<u8>,
    number: u8,
) {
    server
        .write_all(&publish_packet(topic, identifiers, packet, &[number]))
        .await
        .expect("a delivery");
}

/// The first byte of each delivery that waits in the subscription, each one dropped as read.
macro_rules! waiting {
    ($subscriber:ident) => {{
        let mut deliveries = pin!($subscriber.stream());
        let mut numbers = Vec::new();
        while let Poll::Ready(Some(delivery)) = poll!(deliveries.next()) {
            numbers.push(delivery.expect("no error").payload()[0]);
        }
        numbers
    }};
}

/// Behind a backlog larger than the memory a second SUBSCRIBE is still answered: what finds no
/// buffer is dropped, and what was queued stays.
#[tokio::test]
async fn a_subscription_opens_behind_a_backlog_larger_than_the_memory() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    backlog(&mut server, "a", 1, 0, 40).await;
    let _second = open!(runner, server, connected, "b", Qos::AtMostOnce);
    assert_eq!(
        waiting!(first),
        [0, 1, 2],
        "the buffers beside the reader's"
    );
    publish(&mut server, "a", &[1], None, 40).await;
    settle!(runner);
    assert_eq!(waiting!(first), [40]);
}

/// A delivery to be acknowledged takes the buffer of the oldest queued `QoS` 0 one.
#[tokio::test]
async fn a_qos_1_delivery_takes_the_buffer_of_a_queued_qos_0_one() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    let mut second = open!(runner, server, connected, "b", Qos::AtLeastOnce);
    let mut opening = pin!(MqttTopic::new("c").subscribe(&connected));
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    backlog(&mut server, "a", 1, 0, 3).await;
    server
        .write_all(&publish_packet("b", &[2], Some(7), &[9]))
        .await
        .expect("a QoS 1 delivery");
    grant(&mut server, 0).await;
    let _third = drive!(runner, opening, "the third subscription opens").expect("it opens");
    assert_eq!(waiting!(second), [9]);
    assert_eq!(waiting!(first), [1, 2]);
}

/// A `QoS` 0 packet two subscriptions read is evicted from both queues, as one message.
#[tokio::test]
async fn an_evicted_shared_delivery_leaves_every_queue_it_waits_in() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    let mut second = open!(runner, server, connected, "b", Qos::AtLeastOnce);
    publish(&mut server, "a", &[1, 2], None, 0).await;
    publish(&mut server, "a", &[1], None, 1).await;
    publish(&mut server, "a", &[1], None, 2).await;
    publish(&mut server, "b", &[2], Some(7), 9).await;
    settle!(runner);
    assert_eq!(waiting!(first), [1, 2]);
    assert_eq!(waiting!(second), [9]);
}

/// A shared `QoS` 0 delivery one of whose parts a handler holds keeps its buffer: the next one in
/// the queues is evicted.
#[tokio::test]
async fn a_shared_delivery_a_handler_holds_is_not_evicted() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    let mut second = open!(runner, server, connected, "b", Qos::AtLeastOnce);
    publish(&mut server, "a", &[1, 2], None, 0).await;
    publish(&mut server, "a", &[1], None, 1).await;
    publish(&mut server, "a", &[1], None, 2).await;
    let held = take!(runner, second);
    publish(&mut server, "b", &[2], Some(7), 9).await;
    settle!(runner);
    assert_eq!(held.payload(), [0]);
    drop(held);
    assert_eq!(waiting!(first), [0, 2]);
    assert_eq!(waiting!(second), [9]);
}

/// A `QoS` 1 delivery is neither lost nor passed by, whatever `QoS` 0 deliveries arrive around it.
#[tokio::test]
async fn qos_1_deliveries_keep_their_order_among_dropped_qos_0_ones() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtLeastOnce);
    backlog(&mut server, "a", 1, 0, 4).await;
    publish(&mut server, "a", &[1], Some(7), 10).await;
    backlog(&mut server, "a", 1, 4, 1).await;
    publish(&mut server, "a", &[1], Some(8), 11).await;
    settle!(runner);
    assert_eq!(waiting!(first), [2, 10, 11]);
}

/// With every buffer but the reader's in a handler, a `QoS` 0 delivery is dropped, and the session
/// reads on: the next one arrives once a handler has let go.
#[tokio::test]
async fn a_qos_0_delivery_is_dropped_while_handlers_hold_every_other_buffer() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtLeastOnce);
    publish(&mut server, "a", &[1], Some(1), 1).await;
    publish(&mut server, "a", &[1], Some(2), 2).await;
    publish(&mut server, "a", &[1], None, 3).await;
    let _one = take!(runner, first);
    let _two = take!(runner, first);
    let three = take!(runner, first);
    publish(&mut server, "a", &[1], None, 4).await;
    settle!(runner);
    drop(three);
    assert_eq!(waiting!(first), [0_u8; 0]);
    publish(&mut server, "a", &[1], None, 5).await;
    settle!(runner);
    assert_eq!(waiting!(first), [5]);
}

/// The same after a shared packet: its two parts are one buffer, held and then freed.
#[tokio::test]
async fn a_qos_0_delivery_is_dropped_while_a_shared_packet_and_others_fill_the_buffers() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtLeastOnce);
    let mut second = open!(runner, server, connected, "b", Qos::AtLeastOnce);
    for round in 0..3 {
        publish(&mut server, "a", &[1, 2], Some(1), round).await;
        publish(&mut server, "a", &[1], Some(2), 10).await;
        publish(&mut server, "a", &[1], None, 11).await;
        let shared_first = take!(runner, first);
        let shared_second = take!(runner, second);
        let _own = take!(runner, first);
        let at_most_once = take!(runner, first);
        publish(&mut server, "a", &[1], None, 12).await;
        settle!(runner);
        drop(at_most_once);
        assert_eq!(waiting!(first), [0_u8; 0], "round {round}");
        shared_first.ack().await.expect("one part is settled");
        shared_second
            .ack()
            .await
            .expect("the other part is settled");
        settle!(runner);
    }
}

/// The error of the session the subscription ends with, behind what still waits in it.
macro_rules! failure {
    ($runner:ident, $subscriber:ident) => {{
        let mut deliveries = pin!($subscriber.stream());
        loop {
            let next = drive!($runner, deliveries.next(), "the session ends");
            if let Err(error) = next.expect("the session ends with an error") {
                break error;
            }
        }
    }};
}

/// Reads the DISCONNECT and gives its reason code.
async fn disconnected(server: &mut tokio::io::DuplexStream) -> u8 {
    let (kind, body) = sent(server).await;
    assert_eq!(kind, 0xE0, "the DISCONNECT");
    body[0]
}

const PAST_THE_MAXIMUM: &str =
    "the mqtt server sent more QoS 1 and 2 messages than the receive maximum of 1 it was given";

/// One over the maximum with every buffer held: the handlers have their `QoS` 0 delivery, the
/// server's one message is queued, and another arrives.
#[tokio::test]
async fn a_qos_1_delivery_past_the_receive_maximum_ends_the_session() {
    session!(3, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtLeastOnce);
    publish(&mut server, "a", &[1], None, 0).await;
    let _at_most_once = take!(runner, first);
    publish(&mut server, "a", &[1], Some(1), 1).await;
    publish(&mut server, "a", &[1], Some(2), 2).await;
    let reason = drive!(runner, disconnected(&mut server), "the DISCONNECT leaves");
    assert_eq!(reason, 0x93);
    let error = failure!(runner, first);
    assert_eq!(error.to_string(), PAST_THE_MAXIMUM);
}

/// A `QoS` 2 PUBLISH for the subscription `identifier`.
fn exactly_once(topic: &str, identifier: u8, packet: u8) -> Vec<u8> {
    let mut publish = publish_packet(topic, &[identifier], Some(packet), &[packet]);
    publish[0] = 0x34;
    publish
}

/// A resumed session brings what was not acknowledged before the subscriptions are open, up to the
/// receive maximum: none of it is past the maximum.
#[tokio::test]
async fn what_a_resumed_session_sends_again_is_within_the_receive_maximum() {
    session!(4, 8 => runner, server, connected);
    publish(&mut server, "a", &[1], Some(1), 1).await;
    server
        .write_all(&exactly_once("a", 1, 2))
        .await
        .expect("a QoS 2 delivery");
    settle!(runner);
    let mut first = open!(runner, server, connected, "a", Qos::ExactlyOnce);
    settle!(runner);
    assert_eq!(waiting!(first), [1, 2]);
}

#[tokio::test]
async fn one_over_the_receive_maximum_ends_a_resumed_session() {
    session!(3, 8 => runner, server, connected);
    server
        .write_all(&exactly_once("a", 1, 1))
        .await
        .expect("a QoS 2 delivery");
    publish(&mut server, "a", &[1], Some(2), 2).await;
    let reason = drive!(runner, disconnected(&mut server), "the DISCONNECT leaves");
    assert_eq!(reason, 0x93);
    // The handle outlives the session it was for, and is closed with it.
    let _closed = drive!(runner, connected.shutdown(), "the broker shuts down");
}

/// The runner gives up its turn before it drops a delivery, so handlers that are quick lose none of
/// a burst larger than the buffers.
#[tokio::test]
async fn quick_handlers_take_a_whole_burst_of_qos_0_deliveries() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    backlog(&mut server, "a", 1, 0, 20).await;
    let mut numbers = Vec::new();
    for _ in 0..64 {
        assert!(poll!(&mut runner).is_pending());
        numbers.extend(waiting!(first));
        tokio::task::yield_now().await;
    }
    assert_eq!(numbers, (0..20).collect::<Vec<u8>>());
}

#[tokio::test]
async fn a_broker_shuts_down_with_every_buffer_queued() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    backlog(&mut server, "a", 1, 0, 8).await;
    settle!(runner);
    drive!(runner, connected.shutdown(), "the broker shuts down").expect("it shuts down");
    assert!(waiting!(first).len() <= 3);
}

#[tokio::test]
async fn a_subscription_refused_behind_a_backlog_is_reported() {
    session!(4, 8 => runner, server, connected);
    let _first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    backlog(&mut server, "a", 1, 0, 40).await;
    let mut opening = pin!(MqttTopic::new("b").subscribe(&connected));
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    drive!(runner, grant(&mut server, 0x87), "the SUBSCRIBE arrives");
    let refused = drive!(runner, opening, "the refusal arrives");
    assert!(
        matches!(refused, Err(MqttError::Subscribe { code: 0x87 })),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_connection_lost_behind_a_backlog_ends_the_pending_subscription() {
    session!(4, 8 => runner, server, connected);
    let _first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    backlog(&mut server, "a", 1, 0, 40).await;
    let mut opening = pin!(MqttTopic::new("b").subscribe(&connected));
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    server.shutdown().await.expect("the server closes");
    let lost = drive!(runner, opening, "the subscription ends");
    assert!(lost.is_err(), "{lost:?}");
}

/// A publisher that found every packet identifier taken gets the one whose PUBACK stands behind a
/// backlog larger than the memory.
#[tokio::test]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_publisher_waiting_for_an_identifier_gets_the_one_behind_a_backlog() {
    session!(4, 1 => runner, server, connected);
    let _first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    let publisher = MqttPublish::default()
        .qos(Qos::AtLeastOnce)
        .pair(&connected)
        .await
        .expect("the policy pairs");
    let payload: &[u8] = b"x";
    drive!(
        runner,
        publisher.publish(OutgoingMessage::new("r", payload), None),
        "the first publish leaves"
    )
    .expect("it leaves");
    let (kind, body) = sent(&mut server).await;
    assert_eq!(kind, 0x32, "the PUBLISH");
    backlog(&mut server, "a", 1, 0, 40).await;
    // The identifier follows the topic.
    server
        .write_all(&[0x40, 2, body[3], body[4]])
        .await
        .expect("the PUBACK");
    drive!(
        runner,
        publisher.publish(OutgoingMessage::new("r", payload), None),
        "the second publish gets an identifier"
    )
    .expect("it leaves");
}

/// With eight buffers three `QoS` 0 deliveries are in handlers at once: a batch ends there, and the
/// subscription yields no more until one of them is dropped. It asks to be polled all the same, for
/// the poll is what registers the wake of the freed place.
#[tokio::test]
async fn handlers_hold_their_share_of_qos_0_deliveries_and_no_more() {
    session!(8, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    backlog(&mut server, "a", 1, 0, 5).await;
    for _ in 0..16 {
        assert!(poll!(&mut runner).is_pending());
    }
    let hint = first.ready_hint();
    let mut batches = pin!(first.batches(NonZeroUsize::new(8).expect("eight")));
    let mut slot = BatchSlot::with_capacity(NonZeroUsize::new(8).expect("eight"));
    // The messages of the batch just filled into the slot.
    macro_rules! fill {
        () => {{
            let filled = poll!(poll_fn(|cx| batches.as_mut().poll_fill(cx, &mut slot)));
            filled.map(|filled| {
                filled.expect("a batch").expect("no error");
                let mut taken = BatchVec::default();
                slot.hand_over(&mut taken);
                taken
            })
        }};
    }
    let Poll::Ready(mut batch) = fill!() else {
        panic!("a batch waits");
    };
    assert_eq!(batch.len(), 3);
    assert!(hint.may_be_ready(), "deliveries wait");
    assert!(fill!().is_pending());
    batch.pop();
    let Poll::Ready(next) = fill!() else {
        panic!("a place is free");
    };
    assert_eq!(next.iter().map(|m| m.payload()[0]).collect::<Vec<_>>(), [3]);
}
