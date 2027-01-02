//! The order of the deliveries a resumed session sends before the subscriptions are open.

use core::future::{Future, ready};
use core::pin::pin;
use core::time::Duration;
use std::io;

use embedded_io_adapters::tokio_1::FromTokio;
use futures::{StreamExt, poll};
use ruststream::{Broker, IncomingMessage, Subscriber, SubscriptionSource};
use ruststream_rust_mqtt::{MqttBroker, MqttConfig, MqttTopic, Network, Qos};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};

use crate::support::state;

/// A network in memory: the test is the server, and what it writes is there for the runner's
/// next read.
struct Wired(Option<DuplexStream>);

impl Network for Wired {
    type Stream<'net> = FromTokio<DuplexStream>;
    type Error = io::Error;

    fn connect(
        &mut self,
        _: &str,
        _: u16,
    ) -> impl Future<Output = Result<FromTokio<DuplexStream>, io::Error>> {
        let stream = self.0.take().ok_or(io::ErrorKind::ConnectionRefused);
        ready(stream.map(FromTokio::new).map_err(io::Error::from))
    }

    async fn sleep(duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

/// A `QoS` 1 PUBLISH to `topic` naming subscription identifier 1. The packet stays under 128
/// bytes.
fn delivery_qos1(packet: u8, payload: &[u8]) -> Vec<u8> {
    let short = |len: usize| u8::try_from(len).expect("a short packet");
    let mut bytes = vec![
        0x32,
        short(payload.len() + 11),
        0,
        4,
        b'h',
        b'e',
        b'l',
        b'd',
        0,
        packet,
    ];
    bytes.extend_from_slice(&[2, 0x0B, 1]);
    bytes.extend_from_slice(payload);
    bytes
}

/// The next packet the runner sent: its type byte and its body.
async fn sent(server: &mut DuplexStream) -> (u8, Vec<u8>) {
    let kind = server.read_u8().await.expect("a packet");
    let len = server.read_u8().await.expect("its length");
    let mut body = vec![0; usize::from(len)];
    server.read_exact(&mut body).await.expect("its body");
    (kind, body)
}

/// A resumed session's deliveries arrive before the subscriptions are opened. One that arrives
/// between a subscription joining and its SUBSCRIBE leaving comes after the ones held for it.
#[tokio::test]
async fn a_resumed_session_keeps_the_order_of_its_deliveries() {
    let (stream, mut server) = duplex(1024);
    let config = MqttConfig::new("mqtt://server:1883")
        .client_id("held")
        .persistent_session(Duration::from_secs(60));
    let (broker, runner) = MqttBroker::new(state::<8, 128, 2>(), config);
    let mut runner = pin!(runner.run(Wired(Some(stream))));
    let mut connecting = pin!(broker.connect());
    server
        .write_all(&[0x20, 3, 1, 0, 0])
        .await
        .expect("the CONNACK");
    server
        .write_all(&delivery_qos1(1, b"held"))
        .await
        .expect("a delivery of the session");
    let connected = loop {
        assert!(poll!(&mut runner).is_pending());
        if let core::task::Poll::Ready(connected) = poll!(&mut connecting) {
            break connected.expect("the broker connects");
        }
    };
    for _ in 0..4 {
        assert!(poll!(&mut runner).is_pending());
    }

    let mut opening = pin!(
        MqttTopic::new("held")
            .qos(Qos::AtLeastOnce)
            .subscribe(&connected)
    );
    assert!(poll!(&mut opening).is_pending(), "no SUBACK yet");
    server
        .write_all(&delivery_qos1(2, b"newer"))
        .await
        .expect("a newer delivery");
    for _ in 0..4 {
        assert!(poll!(&mut runner).is_pending());
    }

    let (kind, _) = sent(&mut server).await;
    assert_eq!(kind, 0x10, "the CONNECT");
    let (kind, body) = sent(&mut server).await;
    assert_eq!(kind, 0x82, "the SUBSCRIBE");
    server
        .write_all(&[0x90, 4, body[0], body[1], 0, 1])
        .await
        .expect("the SUBACK");
    assert!(poll!(&mut runner).is_pending());
    let mut subscriber = opening.await.expect("the subscription opens");

    let mut deliveries = pin!(subscriber.stream());
    for expected in ["held", "newer"] {
        let delivery = deliveries
            .next()
            .await
            .expect("a delivery")
            .expect("no error");
        assert_eq!(delivery.payload(), expected.as_bytes());
    }
}
