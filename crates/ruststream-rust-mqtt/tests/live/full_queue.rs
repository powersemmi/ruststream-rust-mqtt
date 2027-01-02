//! A subscription whose queue is full: a `QoS` 0 delivery that finds it so is dropped, a `QoS` 1
//! one enters over it, and the reading goes on either way. Scripted: the order of the packets is
//! the subject.

use core::num::NonZeroUsize;
use core::pin::pin;
use std::io::{self, Write};
use std::net::TcpStream as Socket;

use futures::{StreamExt, poll};
use ruststream::{ConnectedBroker, IncomingMessage, Subscriber, SubscriptionSource};
use ruststream_rust_mqtt::{
    ConnectedMqttBroker, MqttError, MqttPublish, MqttSubscriber, MqttTopic, Qos,
};
use tokio::time::timeout;

use crate::support::{
    WAIT, connack, connect, live_broker, next, publish, publisher_of, read_packet, scripted,
};

/// A PUBLISH to `topic` naming subscription `identifier`, at `QoS` 1 under `packet` or at `QoS` 0
/// without one. The packet stays under 128 bytes.
fn sent(topic: u8, identifier: u8, packet: Option<u8>, payload: u8) -> Vec<u8> {
    let (flags, id): (u8, Vec<u8>) = packet.map_or((0x30, Vec::new()), |id| (0x32, vec![0, id]));
    let mut bytes = vec![0, 1, topic];
    bytes.extend(id);
    bytes.extend([2, 0x0B, identifier, payload]);
    let mut whole = vec![flags, u8::try_from(bytes.len()).expect("a short packet")];
    whole.extend(bytes);
    whole
}

/// Answers the CONNECT and the two SUBSCRIBEs.
fn open_both(stream: &mut Socket) -> io::Result<()> {
    read_packet(stream)?;
    stream.write_all(&connack(60, 32))?;
    for _ in 0..2 {
        let (_, body) = read_packet(stream)?;
        stream.write_all(&[0x90, 4, body[0], body[1], 0, 1])?;
    }
    Ok(())
}

/// Reads until the client goes.
fn drain(stream: &mut Socket) {
    while read_packet(stream).is_ok() {}
}

/// The subscription on "j", holding `buffer`, and the one on "m", identifiers 1 and 2.
async fn open_two(
    connected: &ConnectedMqttBroker,
    buffer: usize,
) -> (MqttSubscriber, MqttSubscriber) {
    let mut opened = Vec::new();
    for (topic, buffer) in [("j", buffer), ("m", 16)] {
        let source = MqttTopic::new(topic)
            .qos(Qos::AtLeastOnce)
            .buffer(NonZeroUsize::new(buffer).expect("not zero"));
        opened.push(
            timeout(WAIT, source.subscribe(connected))
                .await
                .expect("the subscription opens in time")
                .expect("the subscription opens"),
        );
    }
    let marker = opened.pop().expect("two subscriptions");
    (opened.pop().expect("two subscriptions"), marker)
}

/// The payloads of what waits in the queue, up to `count`.
async fn take(subscriber: &mut MqttSubscriber, count: usize) -> Vec<u8> {
    let mut taken = Vec::new();
    for _ in 0..count {
        taken.push(next(subscriber).await.payload()[0]);
    }
    taken
}

/// Whether nothing waits: everything the server sent before the marker has been placed.
async fn nothing_waits(subscriber: &mut MqttSubscriber) -> bool {
    let mut deliveries = pin!(subscriber.stream());
    poll!(deliveries.next()).is_pending()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qos_0_past_a_full_queue_is_dropped_and_the_reading_goes_on() {
    let url = scripted(|stream| {
        open_both(stream)?;
        stream.write_all(&sent(b'j', 1, None, 0))?;
        read_packet(stream)?;
        for number in 1..=20 {
            stream.write_all(&sent(b'j', 1, None, number))?;
        }
        stream.write_all(&sent(b'm', 2, None, 99))?;
        read_packet(stream)?;
        stream.write_all(&sent(b'j', 1, None, 100))?;
        drain(stream);
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let (mut jobs, mut marker) = open_two(&connected, 4).await;
    let publisher = publisher_of(&connected, MqttPublish::default().qos(Qos::AtMostOnce)).await;

    // The handler holds one while twenty more arrive.
    let held = next(&mut jobs).await;
    assert_eq!(held.payload(), [0]);
    publish(&publisher, "go", b"flood").await;
    assert_eq!(next(&mut marker).await.payload(), [99]);
    assert_eq!(take(&mut jobs, 4).await, [1, 2, 3, 4]);
    assert!(nothing_waits(&mut jobs).await);
    publish(&publisher, "go", b"more").await;
    assert_eq!(next(&mut jobs).await.payload(), [100]);
    connected.shutdown().await.expect("the broker ends");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qos_1_enters_a_full_queue_in_order_and_qos_0_does_not() {
    let url = scripted(|stream| {
        open_both(stream)?;
        for (packet, payload) in [
            (None, 1),
            (None, 2),
            (Some(1), 3),
            (None, 4),
            (Some(2), 5),
            (None, 6),
            (Some(3), 7),
        ] {
            stream.write_all(&sent(b'j', 1, packet, payload))?;
        }
        stream.write_all(&sent(b'm', 2, None, 99))?;
        drain(stream);
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let (mut jobs, mut marker) = open_two(&connected, 2).await;
    assert_eq!(next(&mut marker).await.payload(), [99]);
    assert_eq!(take(&mut jobs, 5).await, [1, 2, 3, 5, 7]);
    assert!(nothing_waits(&mut jobs).await);
    connected.shutdown().await.expect("the broker ends");
}

/// A server that floods the subscription on "j" past its queue, sends the marker, and goes at the
/// client's next packet.
fn flooded_then_gone() -> String {
    scripted(|stream| {
        open_both(stream)?;
        for number in 1..=10 {
            stream.write_all(&sent(b'j', 1, None, number))?;
        }
        stream.write_all(&sent(b'm', 2, None, 99))?;
        read_packet(stream)?;
        Ok(())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_leaves_what_a_full_queue_holds() {
    let connected = connect(live_broker(&flooded_then_gone())).await;
    let (mut jobs, mut marker) = open_two(&connected, 2).await;
    assert_eq!(next(&mut marker).await.payload(), [99]);
    timeout(WAIT, connected.shutdown())
        .await
        .expect("the shutdown ends")
        .expect("the broker ends");
    assert_eq!(take(&mut jobs, 2).await, [1, 2]);
    let mut deliveries = pin!(jobs.stream());
    assert!(deliveries.next().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_connection_leaves_what_a_full_queue_holds() {
    let connected = connect(live_broker(&flooded_then_gone())).await;
    let (mut jobs, mut marker) = open_two(&connected, 2).await;
    assert_eq!(next(&mut marker).await.payload(), [99]);
    let publisher = publisher_of(&connected, MqttPublish::default().qos(Qos::AtMostOnce)).await;
    publish(&publisher, "go", b"go").await;
    assert_eq!(take(&mut jobs, 2).await, [1, 2]);
    let mut deliveries = pin!(jobs.stream());
    let lost = timeout(WAIT, deliveries.next())
        .await
        .expect("the loss is seen");
    assert!(matches!(lost, Some(Err(MqttError::Connection(_)))));
    assert!(deliveries.next().await.is_none());
}
