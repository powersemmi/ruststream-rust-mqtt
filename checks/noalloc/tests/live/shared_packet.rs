//! A PUBLISH the server sends once for several subscriptions: one buffer for all of them, and when
//! it is acknowledged. Scripted: the stand sends one packet per subscription.

use core::time::Duration;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream as Socket};
use std::sync::mpsc::channel;
use std::thread;

use ruststream::{AckError, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Settle};
use ruststream_rust_mqtt::{MqttConfig, MqttFilter, MqttPublish, MqttSubscriber, Qos};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::timeout;

use crate::support::{
    WAIT, broker_with, connect, leak, next, open_source, publish_packet, publisher_of,
};

const PUBACK: u8 = 0x40;
const PUBLISH_QOS_1: u8 = 0x32;
const SUBSCRIBE: u8 = 0x82;

/// The next packet of the client: its first byte and its body, which stays under 128 bytes.
fn read_packet(stream: &mut Socket) -> io::Result<(u8, Vec<u8>)> {
    let mut head = [0; 2];
    stream.read_exact(&mut head)?;
    let mut body = vec![0; usize::from(head[1])];
    stream.read_exact(&mut body)?;
    Ok((head[0], body))
}

/// The identifier a PUBACK names; `None` for every other packet.
fn acknowledged(packet: &(u8, Vec<u8>)) -> Option<u16> {
    (packet.0 == PUBACK).then(|| u16::from_be_bytes([packet.1[0], packet.1[1]]))
}

/// Accepts one client, takes its CONNECT, answers with `receive_maximum` and grants
/// `subscriptions`, then hands the stream to `script`.
fn scripted(
    receive_maximum: u8,
    subscriptions: usize,
    script: impl FnOnce(&mut Socket) -> io::Result<()> + Send + 'static,
) -> &'static str {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = leak(listener.local_addr().expect("its address").to_string());
    let (ready, serving) = channel();
    thread::spawn(move || {
        let _ = ready.send(());
        let (mut stream, _) = listener.accept().expect("the broker connects");
        let run = |stream: &mut Socket| {
            read_packet(stream)?;
            stream.write_all(&[0x20, 6, 0, 0, 3, 0x21, 0, receive_maximum])?;
            let mut granted = 0;
            while granted < subscriptions {
                let (kind, body) = read_packet(stream)?;
                if kind == SUBSCRIBE {
                    stream.write_all(&[0x90, 4, body[0], body[1], 0, 1])?;
                    granted += 1;
                }
            }
            script(stream)
        };
        let _ = run(&mut stream);
    });
    serving.recv().expect("the server runs");
    address
}

/// How one part of a shared packet ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The handler acknowledges it.
    Acked,
    /// The handler's outcome drops it: `nack(false)`.
    Dropped,
    /// `retry`, a nack: `nack(true)`.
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

/// The buffers of the broker `ends` runs on: one stays the reader's.
const BUFFERS: u8 = 8;

/// One packet that reaches a subscription per entry of `ends`, ended in that order. A marker
/// delivery of its own follows each end, so what the server hears before the marker's PUBACK
/// is what that end sent. Afterwards every buffer but the reader's can be held at once.
async fn ends(ends: &[End]) {
    const SHARED: u8 = 1;
    let parts = u8::try_from(ends.len()).expect("few parts");
    let marker = parts + 1;
    let identifiers: Vec<u8> = (1..marker).collect();
    let (said, mut acknowledgements) = unbounded_channel();
    let url = scripted(32, usize::from(marker), move |stream| {
        stream.write_all(&publish_packet("jobs", &identifiers, Some(SHARED), b"x"))?;
        for id in 2..=parts + 2 {
            stream.write_all(&publish_packet("mark", &[marker], Some(id), b"m"))?;
        }
        loop {
            if let Some(id) = acknowledged(&read_packet(stream)?) {
                let _ = said.send(id);
                if id == u16::from(parts) + 2 {
                    for id in 100..100 + BUFFERS - 1 {
                        stream.write_all(&publish_packet("mark", &[marker], Some(id), b"m"))?;
                    }
                }
            }
        }
    });
    let config = MqttConfig::new(url).client_id("shared");
    let connected = connect(broker_with::<8, 128, 4>(config)).await;
    let mut subscribers = Vec::new();
    for filter in &FILTERS[..ends.len()] {
        subscribers.push(Some(
            open_source(&connected, MqttFilter::new(filter).qos(Qos::AtLeastOnce)).await,
        ));
    }
    let mut marks = open_source(&connected, MqttFilter::new("mark").qos(Qos::AtLeastOnce)).await;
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
        let last = at + 1 == ends.len();
        if last && ends.iter().all(|end| end.settles()) {
            assert_eq!(
                heard(&mut acknowledgements).await,
                u16::from(SHARED),
                "{ends:?}"
            );
        }
        assert_eq!(heard(&mut acknowledgements).await, id, "{ends:?}");
        mark = next(&mut marks).await;
    }
    // Nothing of the shared packet follows the last end.
    mark.ack().await.expect("the marker is acknowledged");
    assert_eq!(
        heard(&mut acknowledgements).await,
        u16::from(parts) + 2,
        "{ends:?}"
    );
    let mut held = Vec::new();
    for _ in 1..BUFFERS {
        held.push(next(&mut marks).await);
    }
    connected.shutdown().await.expect("the broker ends");
}

async fn heard(acknowledgements: &mut UnboundedReceiver<u16>) -> u16 {
    timeout(WAIT, acknowledgements.recv())
        .await
        .expect("a PUBACK in time")
        .expect("the server is there")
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
    ends(&[End::Closed, End::Discarded, End::Acked]).await;
}

/// Messages of the fan-out run.
const TOTAL: u8 = 40;

/// A server that sends `TOTAL` packets, each to `identifiers`, no more at once than the client
/// takes, and acknowledges the client's replies only after it has heard nothing for a second.
fn slow_server(
    identifiers: Vec<u8>,
    said: tokio::sync::mpsc::UnboundedSender<u16>,
) -> &'static str {
    let subscriptions = identifiers.len();
    scripted(20, subscriptions, move |stream| {
        let window = 2;
        let (mut next, mut open) = (1, 0);
        let mut replies = Vec::new();
        stream.set_read_timeout(Some(Duration::from_secs(1)))?;
        loop {
            while next <= TOTAL && open < window {
                stream.write_all(&publish_packet("probe/cmd", &identifiers, Some(next), b"x"))?;
                next += 1;
                open += 1;
            }
            match read_packet(stream) {
                Ok(packet) if packet.0 == PUBLISH_QOS_1 => {
                    let topic = usize::from(u16::from_be_bytes([packet.1[0], packet.1[1]]));
                    replies.push([packet.1[topic + 2], packet.1[topic + 3]]);
                }
                Ok(packet) => {
                    if let Some(id) = acknowledged(&packet) {
                        open -= 1;
                        let _ = said.send(id);
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    for [high, low] in replies.drain(..) {
                        stream.write_all(&[0x40, 2, high, low])?;
                    }
                }
                Err(error) => return Err(error),
            }
        }
    })
}

/// A handler that answers each delivery at `QoS` 1 while it holds it.
#[allow(deprecated)] // The live suites publish raw bytes through `Publisher::publish` itself.
async fn answer<const SUBSCRIPTIONS: usize>(
    mut subscriber: MqttSubscriber<4, 128, SUBSCRIPTIONS>,
    publisher: ruststream_rust_mqtt::MqttPublisher<4, 128, SUBSCRIPTIONS>,
) {
    for _ in 0..TOTAL {
        let delivery = next(&mut subscriber).await;
        publisher
            .publish(OutgoingMessage::new("reply/x", b"r"), None)
            .await
            .expect("the reply goes out");
        delivery.ack().await.expect("the delivery is acknowledged");
    }
}

async fn fan_out(filters: &[&'static str]) {
    let identifiers = (1..=u8::try_from(filters.len()).expect("few")).collect();
    let (said, mut acknowledgements) = unbounded_channel();
    let url = slow_server(identifiers, said);
    let config = MqttConfig::new(url).client_id("fan");
    let connected = connect(broker_with::<4, 128, 4>(config)).await;
    let policy = MqttPublish::default().qos(Qos::AtLeastOnce);
    let mut handlers = tokio::task::JoinSet::new();
    let mut subscribers = Vec::new();
    for filter in filters {
        subscribers
            .push(open_source(&connected, MqttFilter::new(filter).qos(Qos::AtLeastOnce)).await);
    }
    for subscriber in subscribers {
        handlers.spawn(answer(subscriber, publisher_of(&connected, policy).await));
    }
    for id in 1..=TOTAL {
        assert_eq!(
            heard(&mut acknowledgements).await,
            u16::from(id),
            "{filters:?}"
        );
    }
    while let Some(handled) = handlers.join_next().await {
        handled.expect("the handler finishes");
    }
    connected.shutdown().await.expect("the broker ends");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_packet_for_two_subscriptions_does_not_stop_a_service_that_waits_for_identifiers() {
    fan_out(&["probe/+", "probe/cmd"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_packet_for_three_subscriptions_does_not_stop_it_either() {
    fan_out(&["probe/+", "probe/cmd", "#"]).await;
}
