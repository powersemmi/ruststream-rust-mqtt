//! The runner while it waits for an answer of the server: it reads on, drops `QoS` 0 deliveries
//! that find no buffer, and takes the buffer of a queued one for a delivery to be acknowledged.
//!
//! The order of the packets is the subject, so the server is the test itself, over a stream in
//! memory.

use core::future::poll_fn;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Poll;

use futures::{StreamExt, poll};
use ruststream::{
    BatchSlot, BatchStream, BatchSubscriber, BatchVec, Broker, IncomingMessage, OutgoingMessage,
    PublishPolicy, Publisher, ReadyHint, Subscriber, SubscriptionSource,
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
        grant(&mut $server, 0).await;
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

/// Behind a backlog larger than the memory, a second SUBSCRIBE is still answered: what finds no
/// buffer is dropped, and afterwards a full memory stops the reading again, with nothing lost.
#[tokio::test]
async fn a_subscription_opens_behind_a_backlog_and_a_full_memory_then_stops_the_reading() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    backlog(&mut server, "a", 1, 0, 40).await;
    let second = MqttTopic::new("b").subscribe(&connected);
    let mut opening = pin!(second);
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    grant(&mut server, 0).await;
    let _second = drive!(runner, opening, "the second subscription opens").expect("it opens");
    assert_eq!(
        waiting!(first),
        [0, 1, 2],
        "the buffers beside the reader's"
    );

    backlog(&mut server, "a", 1, 40, 12).await;
    let mut numbers = Vec::new();
    for _ in 0..STEPS {
        tokio::task::yield_now().await;
        assert!(poll!(&mut runner).is_pending());
        numbers.extend(waiting!(first));
        if numbers.len() == 12 {
            break;
        }
    }
    assert_eq!(numbers, (40..52).collect::<Vec<u8>>());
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

/// One PUBLISH for two subscriptions needs a buffer for each: a `QoS` 0 copy that finds none is
/// dropped, and a `QoS` 1 copy takes a queued `QoS` 0 delivery's.
#[tokio::test]
async fn a_copy_that_finds_no_buffer_is_dropped_or_evicts() {
    session!(4, 8 => runner, server, connected);
    let mut first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    let mut second = open!(runner, server, connected, "b", Qos::AtLeastOnce);
    let mut opening = pin!(MqttTopic::new("c").subscribe(&connected));
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    backlog(&mut server, "a", 1, 0, 2).await;
    server
        .write_all(&publish_packet("a", &[1, 2], None, &[5]))
        .await
        .expect("a QoS 0 delivery for both");
    grant(&mut server, 0).await;
    let _third = drive!(runner, opening, "the third subscription opens").expect("it opens");
    assert_eq!(waiting!(first), [0, 1, 5]);
    assert_eq!(waiting!(second), [0_u8; 0]);

    let mut opening = pin!(MqttTopic::new("d").subscribe(&connected));
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    backlog(&mut server, "a", 1, 10, 2).await;
    server
        .write_all(&publish_packet("b", &[2, 1], Some(7), &[6]))
        .await
        .expect("a QoS 1 delivery for both");
    grant(&mut server, 0).await;
    let _fourth = drive!(runner, opening, "the fourth subscription opens").expect("it opens");
    assert_eq!(waiting!(second), [6]);
    assert_eq!(waiting!(first), [11, 6]);
}

#[tokio::test]
async fn a_subscription_refused_behind_a_backlog_is_reported() {
    session!(4, 8 => runner, server, connected);
    let _first = open!(runner, server, connected, "a", Qos::AtMostOnce);
    backlog(&mut server, "a", 1, 0, 40).await;
    let mut opening = pin!(MqttTopic::new("b").subscribe(&connected));
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    grant(&mut server, 0x87).await;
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

/// A publisher that finds every packet identifier taken wakes a runner that stopped reading: the
/// answer it waits for stands behind the deliveries that fill the memory.
#[tokio::test]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_publisher_waiting_for_an_identifier_makes_the_runner_read_on() {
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
    // The memory fills and the runner stops, with nothing awaited.
    for _ in 0..16 {
        assert!(poll!(&mut runner).is_pending());
    }
    drive!(
        runner,
        publisher.publish(OutgoingMessage::new("r", payload), None),
        "the second publish gets an identifier"
    )
    .expect("it leaves");
}

/// A publish given up while it waited for an identifier is no longer waited for: a full memory
/// stops the reading again, and nothing is dropped.
#[tokio::test]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_publish_given_up_stops_counting_as_waiting() {
    session!(4, 1 => runner, server, connected);
    let mut subscriber = open!(runner, server, connected, "a", Qos::AtMostOnce);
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
    {
        let mut waiting = pin!(publisher.publish(OutgoingMessage::new("r", payload), None));
        assert!(poll!(&mut waiting).is_pending());
    }
    backlog(&mut server, "a", 1, 0, 40).await;
    let mut numbers = Vec::new();
    for _ in 0..STEPS {
        assert!(poll!(&mut runner).is_pending());
        numbers.extend(waiting!(subscriber));
        tokio::task::yield_now().await;
    }
    assert_eq!(numbers, (0..40).collect::<Vec<u8>>());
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
