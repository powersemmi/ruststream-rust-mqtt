//! What the suites share: the network the live suites run the runner over, and the stand's
//! address.

use core::pin::pin;
use core::time::Duration;
use std::collections::hash_map::RandomState;
use std::env;
use std::hash::{BuildHasher, Hasher};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream as Socket};
use std::sync::mpsc::{Receiver, channel};
use std::thread;

use embedded_io_adapters::tokio_1::FromTokio;
use futures::StreamExt;
use ruststream::runtime::PublishExt;
use ruststream::{Broker, Outgoing, PublishPolicy, Serialized, Subscriber, SubscriptionSource};
use ruststream_rust_mqtt::{
    ConnectedMqttBroker, MqttBroker, MqttConfig, MqttMessage, MqttPublish, MqttPublisher,
    MqttSubscriber, MqttTopic, Network, Qos,
};
use tokio::net::TcpStream;
use tokio::time::timeout;

/// The runner's network on a tokio host: a TCP stream and tokio's clock. A tokio read is
/// cancel-safe, which is what the runner asks of a stream.
pub(crate) struct TokioNetwork;

impl Network for TokioNetwork {
    type Stream<'net> = FromTokio<TcpStream>;
    type Error = io::Error;

    async fn connect(&mut self, host: &str, port: u16) -> Result<FromTokio<TcpStream>, io::Error> {
        let stream = TcpStream::connect((host, port)).await?;
        stream.set_nodelay(true)?;
        Ok(FromTokio::new(stream))
    }

    async fn sleep(duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

/// The stand's anonymous listener, or `None` where no stand runs.
///
/// # Panics
///
/// Where `RUSTSTREAM_REQUIRE_LIVE` is set and the stand's address is not: the recipe that starts
/// the stand sets both, so a live test that would skip itself there is a fault.
pub(crate) fn stand() -> Option<String> {
    let url = env::var("MQTT_TEST_URL").ok();
    assert!(
        url.is_some() || env::var_os("RUSTSTREAM_REQUIRE_LIVE").is_none(),
        "RUSTSTREAM_REQUIRE_LIVE is set, so MQTT_TEST_URL must name the stand"
    );
    url
}

/// The stand's authenticated listener and the password of its user `tester`, or `None` where no
/// stand runs.
///
/// # Panics
///
/// Where `RUSTSTREAM_REQUIRE_LIVE` is set and either variable is not.
pub(crate) fn auth_stand() -> Option<(String, String)> {
    let url = env::var("MQTT_TEST_AUTH_URL").ok();
    let password = env::var("MQTT_TEST_AUTH_PASSWORD").ok();
    assert!(
        (url.is_some() && password.is_some()) || env::var_os("RUSTSTREAM_REQUIRE_LIVE").is_none(),
        "RUSTSTREAM_REQUIRE_LIVE is set, so MQTT_TEST_AUTH_URL and MQTT_TEST_AUTH_PASSWORD must \
         name the authenticated listener"
    );
    url.zip(password)
}

/// A password made up at run time, so no secret is written into the source.
pub(crate) fn made_up_password() -> String {
    RandomState::new().build_hasher().finish().to_string()
}

/// A client identifier no other test of this run uses.
pub(crate) fn unique_client_id(label: &str) -> String {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("rs-rust-mqtt-{label}-{}-{id}", std::process::id())
}

/// A broker on the stand, as a client of its own, whose runner runs on a thread of its own.
///
/// The client keeps a predicate that is not `Sync`, so the runner is not a task a multi-thread
/// runtime moves: it gets a current-thread runtime, as a device gives it a task.
pub(crate) fn live_broker(url: &str) -> MqttBroker {
    live_broker_with(MqttConfig::new(url).client_id(unique_client_id("live")))
}

/// A broker with the given settings, run like [`live_broker`].
pub(crate) fn live_broker_with(config: MqttConfig) -> MqttBroker {
    let (broker, runner) = MqttBroker::new(config);
    thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the runner's runtime builds")
            .block_on(runner.run(TokioNetwork))
    });
    broker
}

/// How long a live test waits for something the stand owes it.
pub(crate) const WAIT: Duration = Duration::from_secs(10);

/// A server written out packet by packet, for the cases where the order of its packets is the
/// subject: mosquitto answers a second SUBSCRIBE anywhere among the retained messages of the
/// first. It grants the first subscription, sends `count` `QoS` 0 deliveries on `topic`, each
/// carrying its number, answers the second SUBSCRIBE with `reason`, and sends a last delivery
/// that says `end`. Returns its address.
pub(crate) fn scripted_server(topic: &'static str, count: u32, reason: u8) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("its address").to_string();
    thread::spawn(move || script(&listener, topic, count, reason));
    address
}

/// A server that names `keep_alive` seconds as the session's keep-alive in its CONNACK, and then
/// says which packet came within `patience`: its type byte, or `None` if none did. Returns its
/// address and that answer.
pub(crate) fn keep_alive_server(
    keep_alive: u16,
    patience: Duration,
) -> (String, Receiver<Option<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("its address").to_string();
    let (said, heard) = channel();
    thread::spawn(move || -> io::Result<()> {
        let (mut stream, _) = listener.accept()?;
        read_packet(&mut stream)?;
        let [high, low] = keep_alive.to_be_bytes();
        stream.write_all(&[0x20, 6, 0, 0, 3, 0x13, high, low])?;
        stream.set_read_timeout(Some(patience))?;
        let _ = said.send(read_packet(&mut stream).ok().map(|(kind, _)| kind));
        stream.set_read_timeout(None)?;
        while read_packet(&mut stream).is_ok() {}
        Ok(())
    });
    (address, heard)
}

/// A server that runs `script` on the first connection. Returns its address.
pub(crate) fn scripted(
    script: impl FnOnce(&mut Socket) -> io::Result<()> + Send + 'static,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("its address").to_string();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept()?;
        script(&mut stream)
    });
    address
}

/// One packet: its type byte and its body.
pub(crate) fn read_packet(stream: &mut Socket) -> io::Result<(u8, Vec<u8>)> {
    let mut kind = [0];
    stream.read_exact(&mut kind)?;
    let (mut len, mut shift, mut byte) = (0usize, 0, [0x80u8]);
    while byte[0] & 0x80 != 0 {
        stream.read_exact(&mut byte)?;
        len |= usize::from(byte[0] & 0x7f) << shift;
        shift += 7;
    }
    let mut body = vec![0; len];
    stream.read_exact(&mut body)?;
    Ok((kind[0], body))
}

/// A CONNACK that names `keep_alive` seconds and a receive maximum of `receive`.
pub(crate) fn connack(keep_alive: u16, receive: u16) -> [u8; 11] {
    let [ka_high, ka_low] = keep_alive.to_be_bytes();
    let [rm_high, rm_low] = receive.to_be_bytes();
    [
        0x20, 9, 0, 0, 6, 0x13, ka_high, ka_low, 0x21, rm_high, rm_low,
    ]
}

/// A `QoS` 0 PUBLISH naming subscription identifier 1. The packet stays under 128 bytes.
pub(crate) fn delivery(topic: &str, payload: &[u8]) -> Vec<u8> {
    let short = |len: usize| u8::try_from(len).expect("a short packet");
    let mut packet = vec![
        0x30,
        short(topic.len() + payload.len() + 5),
        0,
        short(topic.len()),
    ];
    packet.extend_from_slice(topic.as_bytes());
    packet.extend_from_slice(&[2, 0x0B, 1]);
    packet.extend_from_slice(payload);
    packet
}

fn script(listener: &TcpListener, topic: &str, count: u32, reason: u8) -> io::Result<()> {
    let (mut stream, _) = listener.accept()?;
    read_packet(&mut stream)?;
    stream.write_all(&[0x20, 3, 0, 0, 0])?;
    let (_, first) = read_packet(&mut stream)?;
    stream.write_all(&[0x90, 4, first[0], first[1], 0, 0])?;
    for index in 0..count {
        stream.write_all(&delivery(topic, &index.to_be_bytes()))?;
    }
    let (_, second) = read_packet(&mut stream)?;
    stream.write_all(&[0x90, 4, second[0], second[1], 0, reason])?;
    stream.write_all(&delivery(topic, b"end"))?;
    while read_packet(&mut stream).is_ok() {}
    Ok(())
}

/// A topic no other test of this run publishes to.
pub(crate) fn topic(test: &str) -> String {
    format!("ruststream-rust-mqtt/{}/{test}", std::process::id())
}

/// Connects the broker.
pub(crate) async fn connect(broker: MqttBroker) -> ConnectedMqttBroker {
    timeout(WAIT, broker.connect())
        .await
        .expect("the broker connects in time")
        .expect("the broker connects")
}

/// Opens a subscription to `topic` at `qos`.
pub(crate) async fn open(connected: &ConnectedMqttBroker, topic: &str, qos: Qos) -> MqttSubscriber {
    timeout(WAIT, MqttTopic::new(topic).qos(qos).subscribe(connected))
        .await
        .expect("the subscription opens in time")
        .expect("the subscription opens")
}

/// A publisher under `policy`.
pub(crate) async fn publisher_of(
    connected: &ConnectedMqttBroker,
    policy: MqttPublish,
) -> MqttPublisher {
    policy.pair(connected).await.expect("the policy pairs")
}

/// What a test publishes, to the topic it names.
#[derive(Outgoing, Serialized)]
pub(crate) struct Frame(pub(crate) Vec<u8>);

/// Publishes `payload` to `topic`.
pub(crate) async fn publish(publisher: &MqttPublisher, topic: &str, payload: &[u8]) {
    timeout(
        WAIT,
        publisher
            .message(&Frame(payload.to_vec()))
            .to(topic)
            .publish(),
    )
    .await
    .expect("the publish finishes in time")
    .expect("the publish goes out");
}

/// The next delivery of a subscription.
pub(crate) async fn next(subscriber: &mut MqttSubscriber) -> MqttMessage {
    let mut deliveries = pin!(subscriber.stream());
    timeout(WAIT, deliveries.next())
        .await
        .expect("a delivery arrives in time")
        .expect("the stream is open")
        .expect("the delivery is not an error")
}
