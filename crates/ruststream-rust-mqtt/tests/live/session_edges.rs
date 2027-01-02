//! The edges of a session against the live stand: credentials, an address nothing listens on,
//! and what the handles answer after a shutdown.

use core::future::{Future, ready};
use core::pin::pin;
use core::time::Duration;
use std::io;

use embedded_io_adapters::tokio_1::FromTokio;
use futures::{StreamExt, poll};
use ruststream::runtime::{PublishError, PublishExt};
use ruststream::{Broker, ConnectedBroker, IncomingMessage, Subscriber, SubscriptionSource};
use ruststream_rust_mqtt::{
    MqttBroker, MqttConfig, MqttError, MqttPublish, MqttTopic, Network, Qos,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};

use crate::support::{
    Frame, auth_stand, connect, live_broker, live_broker_with, made_up_password, open,
    publisher_of, stand, topic, unique_client_id,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_right_credentials_connect_and_wrong_ones_are_refused() {
    let Some((url, password)) = auth_stand() else {
        return;
    };
    let good = MqttConfig::new(&url)
        .client_id(unique_client_id("auth-good"))
        .credentials("tester", password);
    let connected = connect(live_broker_with(good)).await;
    connected.shutdown().await.expect("the session ends");

    let bad = MqttConfig::new(&url)
        .client_id(unique_client_id("auth-bad"))
        .credentials("tester", made_up_password());
    let refused = live_broker_with(bad).connect().await;
    assert!(
        matches!(refused, Err(MqttError::Connect { .. })),
        "a wrong password is refused at connect: {refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_address_nothing_listens_on_is_refused_at_connect() {
    // Port 9 (discard) is closed on the test host: the TCP connect itself is refused.
    let config = MqttConfig::new("127.0.0.1:9").client_id(unique_client_id("nowhere"));
    let refused = live_broker_with(config).connect().await;
    assert!(
        matches!(refused, Err(MqttError::Connect { .. })),
        "a refused TCP connect is a connect error: {refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn after_a_shutdown_a_publish_is_refused_and_a_stream_ends() {
    let Some(url) = stand() else { return };
    let topic = topic("after-shutdown");
    let connected = connect(live_broker(&url)).await;
    let mut subscriber = open(&connected, &topic, Qos::AtLeastOnce).await;
    let publisher = publisher_of(&connected, MqttPublish::default()).await;
    connected.shutdown().await.expect("the session ends");

    let refused = publisher
        .message(&Frame(b"too late".to_vec()))
        .to(&topic)
        .publish()
        .await
        .expect_err("a publish after shutdown is refused");
    let PublishError::Publish {
        source: MqttError::NotConnected,
        message: Some(message),
    } = refused
    else {
        panic!("the refusal hands the message back: {refused:?}");
    };
    assert_eq!(
        message.payload().map(AsRef::as_ref),
        Some(b"too late".as_slice())
    );

    let mut deliveries = core::pin::pin!(subscriber.stream());
    assert!(
        deliveries.next().await.is_none(),
        "the stream ends with the session"
    );
}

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
    let (broker, runner) = MqttBroker::new(config);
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
