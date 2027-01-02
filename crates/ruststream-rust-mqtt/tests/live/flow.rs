//! The runner's flow control against the live stand: windows larger than the session's
//! maximums, a full subscription queue, the order of deliveries, and the keep-alive.

use core::num::NonZeroUsize;
use core::time::Duration;
use std::io::{self, Write};
use std::net::TcpStream as Socket;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::thread;

use ruststream::runtime::{Control, EmbeddedApp, MountSteps, Mounts};
use ruststream::{ConnectedBroker, Deserialized, IncomingMessage, Settle, subscriber};
use ruststream_rust_mqtt::{MqttBroker, MqttConfig, MqttPublish, MqttTopic, Qos};
use tokio::task::unconstrained;
use tokio::time::timeout;

use crate::support::{
    Frame, TokioNetwork, WAIT, connack, connect, live_broker, live_broker_with, next, open,
    publish, publisher_of, read_packet, scripted, stand, topic, unique_client_id,
};

const PINGREQ: u8 = 0xC0;
const PUBACK: u8 = 0x40;

/// How many jobs the scripted server sends: within the receive maximum of the session, 32.
const JOBS: u8 = 24;

/// The jobs in the order their handlers started.
static STARTED: Mutex<Vec<u8>> = Mutex::new(Vec::new());

#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

#[subscriber(
    MqttTopic::new("jobs").buffer(NonZeroUsize::MIN),
    reply("done")
)]
async fn work(job: &Job<'_>) -> Frame {
    STARTED.lock().expect("the order").push(job.0[0]);
    Frame(job.0.to_vec())
}

#[ruststream::app(runtime = embassy)]
fn workshop(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(broker, |b| b.include(work).pool::<2>())
}

/// A `QoS` 1 PUBLISH of job `number`, naming subscription identifier 1.
fn job(number: u8) -> [u8; 14] {
    let packet_identifier = number + 1;
    [
        0x32,
        12,
        0,
        4,
        b'j',
        b'o',
        b'b',
        b's',
        0,
        packet_identifier,
        2,
        0x0B,
        1,
        number,
    ]
}

/// The server takes one reply at a time, so the runner holds publishes and reads on while the
/// workers take from a queue of one place.
#[tokio::test(flavor = "current_thread")]
async fn two_workers_take_qos_1_deliveries_in_order_while_replies_are_held_back() {
    static CONTROL: Control = Control::new();
    let (acknowledged, acknowledgements) = channel();
    let url = scripted(move |stream| {
        read_packet(stream)?;
        stream.write_all(&connack(60, 1))?;
        let (_, body) = read_packet(stream)?;
        stream.write_all(&[0x90, 4, body[0], body[1], 0, 1])?;
        let mut sent = 0;
        while sent < 4 {
            stream.write_all(&job(sent))?;
            sent += 1;
        }
        let (mut replies, mut acks) = (0, Vec::new());
        while replies < JOBS || acks.len() < usize::from(JOBS) {
            let (kind, body) = read_packet(stream)?;
            match kind & 0xF0 {
                // A reply: another job goes first, and only then the place is freed.
                0x30 => {
                    replies += 1;
                    if sent < JOBS {
                        stream.write_all(&job(sent))?;
                        sent += 1;
                    }
                    let at = 2 + usize::from(body[1]);
                    stream.write_all(&[0x40, 2, body[at], body[at + 1]])?;
                }
                0x40 => acks.push(body[1] - 1),
                _ => {}
            }
        }
        let _ = acknowledged.send(acks);
        Ok(())
    });
    let run = workshop(live_broker(&url)).run(&CONTROL);
    timeout(WAIT, run)
        .await
        .expect("every job is done and the server goes")
        .expect("the run is not an error");

    let jobs: Vec<u8> = (0..JOBS).collect();
    assert_eq!(*STARTED.lock().expect("the order"), jobs);
    let mut acks = acknowledgements.try_recv().expect("the acknowledgements");
    acks.sort_unstable();
    assert_eq!(acks, jobs);
}

/// A server that sends the session of `keep_alive` seconds one `QoS` 1 delivery to its first
/// subscription, then `QoS` 0 deliveries nothing takes, without a pause, and says what the client
/// sent meanwhile: the type of each of its first `packets` packets. Returns its address.
fn flooding_server(keep_alive: u16, packets: usize) -> (String, Receiver<Vec<u8>>) {
    let (said, heard) = channel();
    let url = scripted(move |stream| {
        greet(stream, keep_alive)?;
        let (_, body) = read_packet(stream)?;
        stream.write_all(&[0x90, 4, body[0], body[1], 0, 1])?;
        stream.write_all(&job(0))?;
        let over = Arc::new(AtomicBool::new(false));
        let mut flood = stream.try_clone()?;
        let flooding = thread::spawn({
            let over = Arc::clone(&over);
            move || {
                // A `QoS` 0 PUBLISH to "x" with no properties, many to a write.
                let many = [0x30, 5, 0, 1, b'x', 0, 7].repeat(4096);
                while !over.load(Ordering::Relaxed) && flood.write_all(&many).is_ok() {}
            }
        });
        stream.set_read_timeout(Some(PATIENCE))?;
        let kinds = (0..packets)
            .map_while(|_| read_packet(stream).ok().map(|(kind, _)| kind))
            .collect();
        over.store(true, Ordering::Relaxed);
        let _ = said.send(kinds);
        stream.set_read_timeout(None)?;
        while read_packet(stream).is_ok() {}
        let _ = flooding.join();
        Ok(())
    });
    (url, heard)
}

/// Answers the CONNECT, naming `keep_alive` seconds.
fn greet(stream: &mut Socket, keep_alive: u16) -> io::Result<()> {
    read_packet(stream)?;
    stream.write_all(&connack(keep_alive, 32))
}

/// A broker whose runner runs outside tokio's task budget. The budget makes a socket that has
/// bytes report none every so often, which no device's network does.
fn unbudgeted_broker(url: &str) -> MqttBroker {
    let config = MqttConfig::new(url).client_id(unique_client_id("flood"));
    let (broker, runner) = MqttBroker::new(config);
    thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the runner's runtime builds")
            .block_on(unconstrained(runner.run(TokioNetwork)))
    });
    broker
}

/// How long the flooding server waits for each packet of the client, and for all of them.
const PATIENCE: Duration = Duration::from_secs(3);

/// The server closes a session it hears nothing from, however much it is sending itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_under_an_unbroken_flood_still_pings() {
    let (url, heard) = flooding_server(1, 2);
    let connected = connect(unbudgeted_broker(&url)).await;
    let _subscriber = open(&connected, "jobs", Qos::AtLeastOnce).await;
    let sent = tokio::task::spawn_blocking(move || heard.recv_timeout(WAIT))
        .await
        .expect("the wait ends")
        .expect("the server reports");
    assert_eq!(sent, [PINGREQ, PINGREQ]);
    connected.shutdown().await.expect("the broker ends");
}

/// A handler's acknowledgement is a command of the runner, and the flood must not outlast it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_acknowledgement_goes_out_under_an_unbroken_flood() {
    let (url, heard) = flooding_server(60, 1);
    let connected = connect(unbudgeted_broker(&url)).await;
    let mut subscriber = open(&connected, "jobs", Qos::AtLeastOnce).await;
    let delivery = next(&mut subscriber).await;
    delivery.ack().await.expect("the acknowledgement is taken");
    let sent = tokio::task::spawn_blocking(move || heard.recv_timeout(WAIT))
        .await
        .expect("the wait ends")
        .expect("the server reports");
    assert_eq!(sent, [PUBACK]);
    connected.shutdown().await.expect("the broker ends");
}

/// More messages in a row than the session's windows hold (32 in flight each way): each one is
/// sent, delivered and acknowledged, so neither window fills up for good.
async fn more_than_a_window_in_a_row(qos: Qos) {
    let Some(url) = stand() else { return };
    let topic = topic(&format!("window-{qos:?}"));
    let receiver = connect(live_broker(&url)).await;
    let mut subscriber = open(&receiver, &topic, qos).await;
    let sender = connect(live_broker(&url)).await;
    let publisher = publisher_of(&sender, MqttPublish::default().qos(qos)).await;
    for index in 0..80u32 {
        publish(&publisher, &topic, &index.to_be_bytes()).await;
    }
    for index in 0..80u32 {
        let delivery = next(&mut subscriber).await;
        assert_eq!(delivery.payload(), index.to_be_bytes());
        delivery.ack().await.expect("the delivery acknowledges");
    }
    drop(subscriber);
    receiver.shutdown().await.expect("the receiver ends");
    sender.shutdown().await.expect("the sender ends");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn more_qos_1_messages_than_a_window_go_out_and_come_back() {
    more_than_a_window_in_a_row(Qos::AtLeastOnce).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn more_qos_2_messages_than_a_window_complete_their_handshakes() {
    more_than_a_window_in_a_row(Qos::ExactlyOnce).await;
}

/// A subscription holds 16 deliveries; the runner stops reading while it is full and loses none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_subscription_holds_the_runner_back_without_losing_a_message() {
    let Some(url) = stand() else { return };
    let topic = topic("full-queue");
    let receiver = connect(live_broker(&url)).await;
    let mut subscriber = open(&receiver, &topic, Qos::AtLeastOnce).await;
    let sender = connect(live_broker(&url)).await;
    let publisher = publisher_of(&sender, MqttPublish::default()).await;
    for index in 0..40u32 {
        publish(&publisher, &topic, &index.to_be_bytes()).await;
    }
    // Every message is on its way before the handler takes the first.
    tokio::time::sleep(Duration::from_millis(300)).await;
    for index in 0..40u32 {
        let delivery = next(&mut subscriber).await;
        assert_eq!(delivery.payload(), index.to_be_bytes());
        delivery.ack().await.expect("the delivery acknowledges");
    }
    drop(subscriber);
    receiver.shutdown().await.expect("the receiver ends");
    sender.shutdown().await.expect("the sender ends");
}

/// With a keep-alive of one second, a connection that carries nothing for three is still up:
/// the runner pings, and the server does not close it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_connection_is_kept_alive_by_pings() {
    let Some(url) = stand() else { return };
    let topic = topic("keep-alive");
    let config = MqttConfig::new(&url)
        .client_id(unique_client_id("keep-alive"))
        .keep_alive(Duration::from_secs(1));
    let receiver = connect(live_broker_with(config)).await;
    let mut subscriber = open(&receiver, &topic, Qos::AtLeastOnce).await;
    // The subject is the wall clock of the server's keep-alive timer, 1.5 times the interval.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let sender = connect(live_broker(&url)).await;
    let publisher = publisher_of(&sender, MqttPublish::default()).await;
    publish(&publisher, &topic, b"still here").await;
    let delivery = next(&mut subscriber).await;
    assert_eq!(delivery.payload(), b"still here");
    delivery.ack().await.expect("the delivery acknowledges");
    drop(subscriber);
    receiver.shutdown().await.expect("the receiver ends");
    sender.shutdown().await.expect("the sender ends");
}
