//! A PUBLISH the server sends once for several subscriptions, and when it is acknowledged.
//! Scripted: a broker that sends one packet per subscription never makes it.

use core::num::NonZeroUsize;
use core::time::Duration;
use std::io::{self, Write};
use std::net::TcpStream as Socket;

use ruststream::{AckError, ConnectedBroker, IncomingMessage, Settle, SubscriptionSource};
use ruststream_rust_mqtt::{ConnectedMqttBroker, MqttFilter, MqttSubscriber, Qos};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::timeout;

use crate::support::{WAIT, connack, connect, live_broker, next, read_packet, scripted};

const PUBLISH_QOS_1: u8 = 0x32;
const PUBACK: u8 = 0x40;
const SUBSCRIBE: u8 = 0x82;
/// What the session announces in its CONNECT as the most unacknowledged publishes it takes.
const RECEIVE_MAXIMUM: usize = 32;

/// A `QoS` 1 PUBLISH on `topic` with packet identifier `id`, naming the subscriptions
/// `identifiers`.
fn publish_to(topic: &str, id: u16, identifiers: &[u8]) -> Vec<u8> {
    let short = |len: usize| u8::try_from(len).expect("a short packet");
    let properties = 2 * identifiers.len();
    let mut packet = vec![
        PUBLISH_QOS_1,
        short(topic.len() + properties + 5 + 1),
        0,
        short(topic.len()),
    ];
    packet.extend_from_slice(topic.as_bytes());
    packet.extend_from_slice(&id.to_be_bytes());
    packet.push(short(properties));
    for identifier in identifiers {
        packet.extend_from_slice(&[0x0B, *identifier]);
    }
    packet.push(b'x');
    packet
}

/// Reads until `count` SUBSCRIBE packets are granted.
fn grant(stream: &mut Socket, count: usize) -> io::Result<()> {
    let mut granted = 0;
    while granted < count {
        let (kind, body) = read_packet(stream)?;
        if kind == SUBSCRIBE {
            stream.write_all(&[0x90, 4, body[0], body[1], 0, 1])?;
            granted += 1;
        }
    }
    Ok(())
}

/// The identifier a PUBACK names; `None` for every other packet.
fn acknowledged(packet: &(u8, Vec<u8>)) -> Option<u16> {
    (packet.0 == PUBACK).then(|| u16::from_be_bytes([packet.1[0], packet.1[1]]))
}

/// A server that grants `subscriptions`, sends `packets`, and reports every PUBACK it reads.
fn server(subscriptions: usize, packets: Vec<Vec<u8>>) -> (String, UnboundedReceiver<u16>) {
    let (said, heard) = unbounded_channel();
    let url = scripted(move |stream| {
        read_packet(stream)?;
        stream.write_all(&connack(60, 32))?;
        grant(stream, subscriptions)?;
        for packet in &packets {
            stream.write_all(packet)?;
        }
        loop {
            if let Some(id) = acknowledged(&read_packet(stream)?) {
                let _ = said.send(id);
            }
        }
    });
    (url, heard)
}

async fn open_with_buffer(
    connected: &ConnectedMqttBroker,
    filter: &str,
    buffer: usize,
) -> MqttSubscriber {
    let source = MqttFilter::new(filter)
        .qos(Qos::AtLeastOnce)
        .buffer(NonZeroUsize::new(buffer).expect("not zero"));
    timeout(WAIT, source.subscribe(connected))
        .await
        .expect("the subscription opens in time")
        .expect("the subscription opens")
}

async fn heard(acknowledgements: &mut UnboundedReceiver<u16>) -> u16 {
    timeout(WAIT, acknowledgements.recv())
        .await
        .expect("a PUBACK in time")
        .expect("the server is there")
}

/// How one part of a shared packet ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The handler acknowledges it.
    Acked,
    /// The handler's outcome drops it: `nack(false)`.
    Dropped,
    /// `retry`, `retry_after` with nowhere to keep the copy, a nack: `nack(true)`.
    Requeued,
    /// The delivery is dropped unsettled, with its handler's future.
    Discarded,
    /// The subscription is dropped while the part waits in its queue.
    Closed,
}

impl End {
    const ALL: [Self; 5] = [
        Self::Acked,
        Self::Dropped,
        Self::Requeued,
        Self::Discarded,
        Self::Closed,
    ];

    /// Whether the part counts as done, so that the server may have its acknowledgement.
    const fn settles(self) -> bool {
        matches!(self, Self::Acked | Self::Dropped)
    }
}

/// The subscriptions of the packet's parts, by identifier one and on.
const FILTERS: [&str; 3] = ["jobs", "jobs/#", "+"];

/// One packet that reaches a subscription per entry of `ends`, ended in that order. A marker
/// delivery of its own follows each end, so what the server hears before the marker's PUBACK
/// is what that end sent.
async fn ends(ends: &[End]) {
    const SHARED: u16 = 1;
    let parts = ends.len();
    let marker = u8::try_from(parts + 1).expect("few parts");
    let identifiers: Vec<u8> = (1..marker).collect();
    let mut packets = vec![publish_to("jobs", SHARED, &identifiers)];
    for index in 0..=parts {
        let id = u16::try_from(index).expect("few parts") + 2;
        packets.push(publish_to("mark", id, &[marker]));
    }
    let (url, mut acknowledgements) = server(parts + 1, packets);
    let connected = connect(live_broker(&url)).await;
    let mut subscribers = Vec::new();
    for filter in &FILTERS[..parts] {
        subscribers.push(Some(open_with_buffer(&connected, filter, 4).await));
    }
    let mut marks = open_with_buffer(&connected, "mark", 8).await;
    // The first marker is behind the shared packet: every part is in its queue by now.
    let mut mark = next(&mut marks).await;

    for (at, end) in ends.iter().enumerate() {
        if *end == End::Closed {
            drop(subscribers[at].take());
        } else {
            let part = next(subscribers[at].as_mut().expect("open")).await;
            assert_eq!(part.payload(), b"x");
            match end {
                End::Acked => part.ack().await.expect("a part is acknowledged"),
                End::Dropped => part.nack(false).await.expect("a part is dropped"),
                End::Requeued => {
                    assert!(matches!(part.nack(true).await, Err(AckError::Unsupported)));
                }
                End::Discarded | End::Closed => drop(part),
            }
        }
        mark.ack().await.expect("the marker is acknowledged");
        let id = u16::try_from(at).expect("few parts") + 2;
        let last = at + 1 == parts;
        if last && ends.iter().all(|end| end.settles()) {
            assert_eq!(heard(&mut acknowledgements).await, SHARED, "{ends:?}");
        }
        assert_eq!(heard(&mut acknowledgements).await, id, "{ends:?}");
        mark = next(&mut marks).await;
    }
    // Nothing of the shared packet follows the last end.
    mark.ack().await.expect("the marker is acknowledged");
    assert_eq!(
        heard(&mut acknowledgements).await,
        u16::try_from(parts).expect("few parts") + 2,
        "{ends:?}"
    );
    connected.shutdown().await.expect("the broker ends");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_packet_is_acknowledged_once_both_parts_are_settled_and_not_otherwise() {
    for first in End::ALL {
        for second in End::ALL {
            ends(&[first, second]).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_packet_of_three_parts_waits_for_the_third() {
    ends(&[End::Acked, End::Dropped, End::Acked]).await;
    ends(&[End::Acked, End::Acked, End::Requeued]).await;
}

/// A server that holds to the receive maximum the client announced: it sends `total` packets,
/// each to both subscriptions, never more than that many unacknowledged. It reports the number
/// it had sent when it stopped hearing anything, then every PUBACK.
fn window_server(total: u16) -> (String, UnboundedReceiver<u16>, UnboundedReceiver<usize>) {
    let (said, heard) = unbounded_channel();
    let (stalled, at) = unbounded_channel();
    let url = scripted(move |stream| {
        read_packet(stream)?;
        stream.write_all(&connack(60, 32))?;
        grant(stream, 2)?;
        stream.set_read_timeout(Some(Duration::from_millis(500)))?;
        let (mut next, mut open) = (1, 0);
        let mut reported = false;
        loop {
            while next <= total && open < RECEIVE_MAXIMUM {
                stream.write_all(&publish_to("jobs", next, &[1, 2]))?;
                next += 1;
                open += 1;
            }
            match read_packet(stream) {
                Ok(packet) => {
                    if let Some(id) = acknowledged(&packet) {
                        open -= 1;
                        let _ = said.send(id);
                    }
                }
                Err(_) if !reported => {
                    reported = true;
                    let _ = stalled.send(usize::from(next - 1));
                    stream.set_read_timeout(None)?;
                }
                Err(error) => return Err(error),
            }
        }
    });
    (url, heard, at)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_subscription_holds_the_server_within_the_receive_maximum() {
    held_within_the_receive_maximum(128).await;
    // Every delivery past the fourth enters over the queue.
    held_within_the_receive_maximum(4).await;
}

async fn held_within_the_receive_maximum(buffer: usize) {
    const TOTAL: u16 = 100;
    let (url, mut acknowledgements, mut stalled) = window_server(TOTAL);
    let connected = connect(live_broker(&url)).await;
    let mut quick = open_with_buffer(&connected, "jobs", buffer).await;
    let mut slow = open_with_buffer(&connected, "jobs/#", buffer).await;

    // The quick one takes whatever arrives, and the slow one nothing.
    let mut taken = 0;
    let sent = loop {
        tokio::select! {
            delivery = next(&mut quick) => {
                delivery.ack().await.expect("the quick part is acknowledged");
                taken += 1;
            }
            sent = stalled.recv() => break sent.expect("the server reports"),
        }
    };
    assert_eq!(sent, RECEIVE_MAXIMUM);
    assert_eq!(taken, RECEIVE_MAXIMUM);
    assert!(acknowledgements.try_recv().is_err());

    for id in 1..=TOTAL {
        let part = next(&mut slow).await;
        part.ack().await.expect("the slow part is acknowledged");
        assert_eq!(heard(&mut acknowledgements).await, id);
        if taken < usize::from(TOTAL) {
            next(&mut quick).await.ack().await.expect("the quick part");
            taken += 1;
        }
    }
    connected.shutdown().await.expect("the broker ends");
}
