//! The runner's flow control against the live stand: windows larger than the session's
//! maximums, a full subscription queue, the order of deliveries, and the keep-alive.

use core::num::NonZeroUsize;
use core::time::Duration;
use std::io::Write;
use std::sync::Mutex;
use std::sync::mpsc::channel;

use ruststream::runtime::{Control, EmbeddedApp, MountSteps, Mounts};
use ruststream::{ConnectedBroker, Deserialized, IncomingMessage, Settle, subscriber};
use ruststream_rust_mqtt::{MqttBroker, MqttConfig, MqttPublish, MqttTopic, Qos};
use tokio::time::timeout;

use crate::support::{
    Frame, WAIT, connack, connect, live_broker, live_broker_with, next, open, publish,
    publisher_of, read_packet, scripted, stand, topic, unique_client_id,
};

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
