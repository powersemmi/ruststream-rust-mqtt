//! An answer the server owes may never come, and the session then ends with an error that says
//! what it waited for. The server is written out packet by packet, and names a keep-alive of one
//! second, which is the limit.

use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;
use std::io::{self, Write};
use std::net::TcpStream as Socket;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::thread;

use embedded_io_adapters::tokio_1::FromTokio;
use embedded_io_async::{ErrorKind, ErrorType, Read, Write as AsyncWrite};
use futures::future::join_all;
use futures::{join, poll};
use ruststream::runtime::Control;
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, PublishError, PublishExt};
use ruststream::{ConnectedBroker, Deserialized, IncomingMessage, SubscriptionSource, subscriber};
use ruststream_rust_mqtt::{
    ConnectedMqttBroker, MqttBroker, MqttConfig, MqttError, MqttPublish, MqttPublisher, MqttTopic,
    Network, Qos,
};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::support::{
    Frame, TokioNetwork, WAIT, connack, connect, delivery, live_broker, live_broker_with, next,
    open, publisher_of, read_packet, scripted, unique_client_id,
};

const PINGREQ: u8 = 0xC0;

/// Answers the CONNECT, naming `keep_alive` seconds and a receive maximum of `receive`.
fn greet(stream: &mut Socket, keep_alive: u16, receive: u16) -> io::Result<()> {
    read_packet(stream)?;
    stream.write_all(&connack(keep_alive, receive))
}

/// Reads the SUBSCRIBE and grants it.
fn grant(stream: &mut Socket) -> io::Result<()> {
    let (_, body) = read_packet(stream)?;
    stream.write_all(&[0x90, 4, body[0], body[1], 0, 0])
}

/// The packet identifier of a PUBLISH that has one.
fn identifier(publish: &[u8]) -> [u8; 2] {
    let at = 2 + usize::from(u16::from_be_bytes([publish[0], publish[1]]));
    [publish[at], publish[at + 1]]
}

/// The next PUBLISH, whatever pings come before it.
fn next_publish(stream: &mut Socket) -> io::Result<Vec<u8>> {
    loop {
        let (kind, body) = read_packet(stream)?;
        if kind & 0xF0 == 0x30 {
            return Ok(body);
        }
    }
}

/// Reads until the client goes.
fn drain(stream: &mut Socket) {
    while read_packet(stream).is_ok() {}
}

/// Sends `QoS` 0 deliveries of the first subscription until the client goes.
fn flood(stream: &mut Socket) {
    let mut reader = stream.try_clone().expect("a second handle");
    thread::spawn(move || drain(&mut reader));
    let packet = delivery("flood", b"x");
    while stream.write_all(&packet).is_ok() {}
}

async fn open_result(connected: &ConnectedMqttBroker, topic: &str) -> Result<(), MqttError> {
    timeout(
        WAIT,
        MqttTopic::new(topic)
            .qos(Qos::AtMostOnce)
            .subscribe(connected),
    )
    .await
    .expect("the subscription is answered in time")
    .map(drop)
}

async fn send(publisher: &MqttPublisher, payload: &[u8]) -> Result<(), MqttError> {
    let frame = Frame(payload.to_vec());
    let sent = publisher.message(&frame).to("t").publish();
    timeout(WAIT, sent)
        .await
        .expect("the publish is answered in time")
        .map_err(|error| match error {
            PublishError::Publish { source, .. } => source,
            error => panic!("the broker was not reached: {error}"),
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscribe_without_an_answer_ends_the_session() {
    let url = scripted(|stream| {
        greet(stream, 1, 8)?;
        read_packet(stream)?;
        drain(stream);
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let error = open_result(&connected, "valve/set")
        .await
        .expect_err("no SUBACK");
    assert_eq!(
        error,
        MqttError::NoAnswer {
            awaited: "SUBACK for \"valve/set\"".into(),
            waited: Duration::from_secs(1),
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deliveries_do_not_extend_the_wait_for_a_suback() {
    let url = scripted(|stream| {
        greet(stream, 1, 8)?;
        grant(stream)?;
        flood(stream);
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let first = open(&connected, "flood", Qos::AtMostOnce).await;
    let error = open_result(&connected, "second")
        .await
        .expect_err("no SUBACK");
    assert!(matches!(error, MqttError::NoAnswer { .. }), "{error}");
    drop(first);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_a_keep_alive_the_wait_has_no_limit() {
    let url = scripted(|stream| {
        greet(stream, 0, 8)?;
        drain(stream);
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let opened = MqttTopic::new("t").subscribe(&connected);
    // Past the interval the client asked for, which the server switched off.
    assert!(timeout(Duration::from_secs(2), opened).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscribe_whose_connection_ends_is_answered() {
    let url = scripted(|stream| {
        greet(stream, 60, 8)?;
        read_packet(stream)?;
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let error = open_result(&connected, "t")
        .await
        .expect_err("the connection ended");
    assert!(
        matches!(&error, MqttError::Subscribe { filter, .. } if filter == "t"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_publish_without_room_is_not_sent() {
    let url = scripted(|stream| {
        greet(stream, 1, 1)?;
        next_publish(stream)?;
        drain(stream);
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let publisher = publisher_of(&connected, MqttPublish::default()).await;
    send(&publisher, b"first").await.expect("there is room");
    let error = send(&publisher, b"second").await.expect_err("no PUBACK");
    assert_eq!(
        error,
        MqttError::NotSent {
            topic: "t".into(),
            reason: "mqtt: the server sent no acknowledgement of an earlier publish within 1s"
                .into(),
        }
    );
    assert_eq!(
        send(&publisher, b"third").await,
        Err(MqttError::NotConnected)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_gets_through_to_a_held_publish() {
    // No keep-alive, so nothing but the shutdown ends the wait.
    let url = scripted(|stream| {
        greet(stream, 0, 1)?;
        next_publish(stream)?;
        drain(stream);
        Ok(())
    });
    let connected = connect(live_broker_with(
        MqttConfig::new(url.trim_start_matches("mqtt://"))
            .client_id(unique_client_id("shutdown"))
            .keep_alive(Duration::ZERO),
    ))
    .await;
    let publisher = publisher_of(&connected, MqttPublish::default()).await;
    send(&publisher, b"first").await.expect("there is room");
    let mut second = pin!(send(&publisher, b"second"));
    // One poll stages the publish, so the runner has it before the shutdown.
    assert!(poll!(second.as_mut()).is_pending(), "no PUBACK");
    let (closed, second) = join!(timeout(WAIT, connected.shutdown()), second);
    closed
        .expect("the shutdown gets through")
        .expect("the session ends cleanly");
    assert_eq!(
        second,
        Err(MqttError::NotSent {
            topic: "t".into(),
            reason: "the broker is shutting down".into(),
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deliveries_do_not_extend_the_wait_for_room() {
    let url = scripted(|stream| {
        greet(stream, 1, 1)?;
        grant(stream)?;
        next_publish(stream)?;
        flood(stream);
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let first = open(&connected, "flood", Qos::AtMostOnce).await;
    let publisher = publisher_of(&connected, MqttPublish::default()).await;
    send(&publisher, b"first").await.expect("there is room");
    let error = send(&publisher, b"second").await.expect_err("no PUBACK");
    assert!(matches!(error, MqttError::NotSent { .. }), "{error}");
    drop(first);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_publish_whose_connection_ends_is_not_sent() {
    let url = scripted(|stream| {
        greet(stream, 1, 1)?;
        let first = identifier(&next_publish(stream)?);
        // The PUBREC starts the wait anew, so the ping is due well before its end: the ping
        // says the client still waits, and the server goes.
        thread::sleep(Duration::from_millis(500));
        stream.write_all(&[0x50, 2, first[0], first[1]])?;
        assert_eq!(read_packet(stream)?.0, 0x62);
        assert_eq!(read_packet(stream)?.0, PINGREQ);
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let exactly_once = MqttPublish::default().qos(Qos::ExactlyOnce);
    let publisher = publisher_of(&connected, exactly_once).await;
    send(&publisher, b"first").await.expect("there is room");
    let error = send(&publisher, b"second")
        .await
        .expect_err("the connection ended");
    assert!(
        matches!(&error, MqttError::NotSent { reason, .. } if reason.contains("connection lost")),
        "{error}"
    );
}

/// A server whose acknowledgements come in two halves: the PUBREC of `QoS` 2 starts the wait
/// anew, and the client pings while its publish is held.
fn slow_handshake(said: Sender<u8>) -> impl FnOnce(&mut Socket) -> io::Result<()> + Send {
    move |stream| {
        greet(stream, 1, 1)?;
        let first = identifier(&next_publish(stream)?);
        thread::sleep(Duration::from_millis(700));
        stream.write_all(&[0x50, 2, first[0], first[1]])?;
        assert_eq!(read_packet(stream)?.0, 0x62);
        let _ = said.send(read_packet(stream)?.0);
        thread::sleep(Duration::from_millis(500));
        stream.write_all(&[0x70, 2, first[0], first[1]])?;
        let second = identifier(&next_publish(stream)?);
        stream.write_all(&[0x50, 2, second[0], second[1]])?;
        assert_eq!(read_packet(stream)?.0, 0x62);
        stream.write_all(&[0x70, 2, second[0], second[1]])?;
        drain(stream);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_acknowledgement_starts_the_wait_anew_and_pings_go_on() {
    let (said, heard) = channel();
    let url = scripted(slow_handshake(said));
    let connected = connect(live_broker(&url)).await;
    let exactly_once = MqttPublish::default().qos(Qos::ExactlyOnce);
    let publisher = publisher_of(&connected, exactly_once).await;
    send(&publisher, b"first").await.expect("there is room");
    send(&publisher, b"second")
        .await
        .expect("room comes in time");
    assert_eq!(heard.recv_timeout(WAIT), Ok(PINGREQ));
    connected.shutdown().await.expect("the broker ends");
}

/// A `QoS` 1 PUBLISH to "t" naming subscription identifier 1, its packet identifier its payload.
fn numbered(number: u8) -> [u8; 11] {
    [0x32, 9, 0, 1, b't', 0, number, 2, 0x0B, 1, number]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delivery_set_aside_moves_while_a_publish_is_held() {
    let (said, held) = oneshot::channel();
    let (release, released) = channel::<()>();
    let url = scripted(move |stream| {
        greet(stream, 60, 1)?;
        grant(stream)?;
        let first = identifier(&next_publish(stream)?);
        // The queue holds one: the second is set aside.
        stream.write_all(&numbered(1))?;
        stream.write_all(&numbered(2))?;
        // A PUBREL for an identifier nobody knows. With a delivery set aside the client reads
        // only while its publish is held, so its PUBCOMP says the publish is held.
        stream.write_all(&[0x62, 2, 0, 99])?;
        assert_eq!(read_packet(stream)?.0, 0x70);
        let _ = said.send(());
        let _ = released.recv_timeout(WAIT);
        stream.write_all(&[0x40, 2, first[0], first[1]])?;
        next_publish(stream)?;
        drain(stream);
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    let mut subscriber = timeout(
        WAIT,
        MqttTopic::new("t")
            .qos(Qos::AtLeastOnce)
            .buffer(NonZeroUsize::MIN)
            .subscribe(&connected),
    )
    .await
    .expect("the subscription is answered in time")
    .expect("the subscription opens");
    let publisher = publisher_of(&connected, MqttPublish::default()).await;
    send(&publisher, b"first").await.expect("there is room");
    let (second, ()) = tokio::join!(send(&publisher, b"second"), async {
        timeout(WAIT, held)
            .await
            .expect("the publish is held in time")
            .expect("the server is there");
        for number in [1, 2] {
            assert_eq!(next(&mut subscriber).await.payload(), [number]);
        }
        let _ = release.send(());
    });
    second.expect("room comes");
}

/// A `NotSent` answer to a publish to "t".
fn not_sent(reason: impl Into<String>) -> MqttError {
    MqttError::NotSent {
        topic: "t".into(),
        reason: reason.into(),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn publishes_queued_behind_a_held_one_are_not_sent_when_the_connection_is_lost() {
    let (release, released) = channel::<()>();
    let url = scripted(move |stream| {
        greet(stream, 60, 1)?;
        next_publish(stream)?;
        let _ = released.recv_timeout(WAIT);
        Ok(())
    });
    let (broker, runner) =
        MqttBroker::new(MqttConfig::new(url).client_id(unique_client_id("queued")));
    // The runner is polled by this task alone, so the order of the publishes is the test's.
    let test = async {
        let connected = connect(broker).await;
        let publisher = publisher_of(&connected, MqttPublish::default()).await;
        send(&publisher, b"first").await.expect("there is room");
        // One is held, and the rest fill every slot and leave one publish waiting for a slot.
        let mut queued: Vec<_> = (0..9)
            .map(|_| Box::pin(send(&publisher, b"queued")))
            .collect();
        for publish in &mut queued {
            assert!(poll!(publish.as_mut()).is_pending(), "no PUBACK");
        }
        release.send(()).expect("the server is there");
        let answers = join_all(queued).await;
        let Err(MqttError::NotSent { reason, .. }) = &answers[0] else {
            panic!("the held publish: {:?}", answers[0]);
        };
        assert!(reason.contains("connection lost"), "{reason}");
        assert_eq!(answers, vec![Err(not_sent(reason.clone())); 9]);
        assert_eq!(
            send(&publisher, b"late").await,
            Err(MqttError::NotConnected)
        );
    };
    tokio::select! {
        _ = runner.run(TokioNetwork) => {}
        () = test => {}
    }
}

#[tokio::test(flavor = "current_thread")]
async fn publishes_queued_behind_a_held_one_are_not_sent_at_a_shutdown() {
    let url = scripted(|stream| {
        greet(stream, 0, 1)?;
        next_publish(stream)?;
        drain(stream);
        Ok(())
    });
    let (broker, runner) = MqttBroker::new(
        MqttConfig::new(url)
            .client_id(unique_client_id("stopped"))
            .keep_alive(Duration::ZERO),
    );
    let test = async {
        let connected = connect(broker).await;
        let publisher = publisher_of(&connected, MqttPublish::default()).await;
        send(&publisher, b"first").await.expect("there is room");
        let mut held = pin!(send(&publisher, b"held"));
        let mut before = pin!(send(&publisher, b"before"));
        assert!(poll!(held.as_mut()).is_pending());
        assert!(poll!(before.as_mut()).is_pending());
        let mut closed = pin!(connected.shutdown());
        assert!(poll!(closed.as_mut()).is_pending());
        // Queued behind the shutdown, so the runner never reads it.
        let mut behind = pin!(send(&publisher, b"behind"));
        assert!(poll!(behind.as_mut()).is_pending());
        let (closed, held, before, behind) = join!(closed, held, before, behind);
        closed.expect("the session ends cleanly");
        for answer in [held, before, behind] {
            assert_eq!(answer, Err(not_sent("the broker is shutting down")));
        }
        assert_eq!(
            send(&publisher, b"late").await,
            Err(MqttError::NotConnected)
        );
    };
    tokio::select! {
        _ = runner.run(TokioNetwork) => {}
        () = test => {}
    }
}

/// A network whose writes fail once `broken` is set.
struct Breaking {
    broken: Arc<AtomicBool>,
}

struct BreakingStream {
    stream: FromTokio<TcpStream>,
    broken: Arc<AtomicBool>,
}

impl ErrorType for BreakingStream {
    type Error = ErrorKind;
}

impl Read for BreakingStream {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, ErrorKind> {
        self.stream.read(buf).await.map_err(|_| ErrorKind::Other)
    }
}

impl AsyncWrite for BreakingStream {
    async fn write(&mut self, buf: &[u8]) -> Result<usize, ErrorKind> {
        if self.broken.load(Ordering::Relaxed) {
            return Err(ErrorKind::ConnectionReset);
        }
        self.stream.write(buf).await.map_err(|_| ErrorKind::Other)
    }

    async fn flush(&mut self) -> Result<(), ErrorKind> {
        self.stream.flush().await.map_err(|_| ErrorKind::Other)
    }
}

impl Network for Breaking {
    type Stream<'net> = BreakingStream;
    type Error = io::Error;

    async fn connect(&mut self, host: &str, port: u16) -> io::Result<BreakingStream> {
        Ok(BreakingStream {
            stream: FromTokio::new(TcpStream::connect((host, port)).await?),
            broken: Arc::clone(&self.broken),
        })
    }

    async fn sleep(duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_publish_whose_write_fails_has_an_unknown_outcome() {
    let url = scripted(|stream| {
        greet(stream, 60, 8)?;
        drain(stream);
        Ok(())
    });
    let failing = Arc::new(AtomicBool::new(false));
    let (broker, runner) =
        MqttBroker::new(MqttConfig::new(url).client_id(unique_client_id("breaking")));
    let network = Breaking {
        broken: Arc::clone(&failing),
    };
    let test = async {
        let connected = connect(broker).await;
        let publisher = publisher_of(&connected, MqttPublish::default()).await;
        failing.store(true, Ordering::Relaxed);
        let mut lost = pin!(send(&publisher, b"lost"));
        let mut behind = pin!(send(&publisher, b"behind"));
        assert!(poll!(lost.as_mut()).is_pending());
        assert!(poll!(behind.as_mut()).is_pending());
        let (lost, behind) = join!(lost, behind);
        let error = lost.expect_err("the write fails");
        assert!(
            matches!(&error, MqttError::Connection(reason) if reason.contains("unknown")),
            "{error}"
        );
        let error = behind.expect_err("the connection is gone");
        assert!(
            matches!(&error, MqttError::NotSent { reason, .. } if reason.contains("connection")),
            "{error}"
        );
    };
    tokio::select! {
        _ = runner.run(network) => {}
        () = test => {}
    }
}

#[derive(Deserialized)]
struct Command<'a>(&'a [u8]);

#[subscriber(MqttTopic::new("device/command"))]
async fn command(command: &Command<'_>) -> HandlerOutcome {
    let _ = command.0;
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn device(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(broker, |b| b.include(command))
}

#[tokio::test(flavor = "current_thread")]
async fn a_lost_connection_is_seen_as_an_ended_stream() {
    static CONTROL: Control = Control::new();
    let url = scripted(|stream| {
        greet(stream, 60, 8)?;
        grant(stream)
    });
    let run = device(live_broker(&url)).run(&CONTROL);
    timeout(WAIT, run)
        .await
        .expect("the app ends with its stream")
        .expect("the run is not an error");
    assert!(CONTROL.stream_ended());
}
