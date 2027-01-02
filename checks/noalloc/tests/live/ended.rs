//! What a session that ended tells the service: the outcome of the publish whose write failed, what
//! the callers still waiting hear, and the subscription streams that closed under the app.

use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use embedded_io_adapters::tokio_1::FromTokio;
use embedded_io_async::{ErrorType, Read, Write};
use futures::poll;
use ruststream::runtime::{Control, EmbeddedApp, HandlerOutcome, Health, Mounts};
use ruststream::{
    Broker, ConnectedBroker, Deserialized, OutgoingMessage, PublishPolicy, Publisher,
    SubscriptionSource, subscriber,
};
use ruststream_rust_mqtt::{
    MqttBroker, MqttConfig, MqttError, MqttPublish, MqttTopic, Network, Qos,
};
use tokio::io::{AsyncWriteExt, DuplexStream, duplex};

use super::waits::STEPS;
use crate::support::{Wired, sent, state};

/// A stream in memory whose writes fail once the test breaks it, while its reads stay open.
struct Breakable {
    stream: FromTokio<DuplexStream>,
    broken: Arc<AtomicBool>,
}

impl Breakable {
    fn check(&self) -> io::Result<()> {
        if self.broken.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        Ok(())
    }
}

impl ErrorType for Breakable {
    type Error = io::Error;
}

impl Read for Breakable {
    async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buf).await
    }
}

impl Write for Breakable {
    async fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.check()?;
        self.stream.write(buf).await
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.check()?;
        self.stream.flush().await
    }
}

struct Breaking(Option<Breakable>);

impl Network for Breaking {
    type Stream<'net> = Breakable;
    type Error = io::Error;

    async fn connect(&mut self, _: &str, _: u16) -> io::Result<Breakable> {
        self.0
            .take()
            .ok_or_else(|| io::ErrorKind::ConnectionRefused.into())
    }

    async fn sleep(duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_publish_whose_write_failed_has_an_unknown_outcome() {
    let (stream, mut server) = duplex(16 * 1024);
    let broken = Arc::new(AtomicBool::new(false));
    let network = Breaking(Some(Breakable {
        stream: FromTokio::new(stream),
        broken: Arc::clone(&broken),
    }));
    let config = MqttConfig::new("mqtt://server:1883").client_id("ended");
    let (broker, runner) = MqttBroker::new(state::<4, 128, 4>(), config);
    let mut runner = pin!(runner.run(network));
    server
        .write_all(&[0x20, 3, 0, 0, 0])
        .await
        .expect("the CONNACK");
    let connected =
        drive!(runner, broker.connect(), "the broker connects").expect("the broker connects");
    sent(&mut server).await;
    let publisher = MqttPublish::default()
        .qos(Qos::AtLeastOnce)
        .pair(&connected)
        .await
        .expect("the policy pairs");

    broken.store(true, Ordering::Relaxed);
    let error = drive!(
        runner,
        publisher.publish(OutgoingMessage::new("r", b"x".as_slice()), None),
        "the publish answers"
    )
    .expect_err("the write failed");
    assert_eq!(
        error.into_error(),
        MqttError::Connection("a write failed: the outcome of the publish is unknown")
    );
}

/// A broker over a stream in memory whose server grants one `QoS` 1 publish at a time, with no
/// keep-alive, so nothing but the test ends a wait.
macro_rules! patient {
    ($runner:ident, $server:ident, $connected:ident) => {
        let (stream, mut $server) = duplex(16 * 1024);
        let config = MqttConfig::new("mqtt://server:1883")
            .client_id("ended")
            .keep_alive(Duration::ZERO);
        let (broker, runner) = MqttBroker::new(state::<4, 128, 4>(), config);
        let mut $runner = pin!(runner.run(Wired(Some(stream))));
        $server
            .write_all(&[0x20, 6, 0, 0, 3, 0x21, 0, 1])
            .await
            .expect("the CONNACK");
        let $connected =
            drive!($runner, broker.connect(), "the broker connects").expect("the broker connects");
        sent(&mut $server).await;
    };
}

#[tokio::test]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_shutdown_gets_through_to_a_publish_that_waits() {
    patient!(runner, server, connected);
    let publisher = MqttPublish::default()
        .qos(Qos::AtLeastOnce)
        .pair(&connected)
        .await
        .expect("the policy pairs");
    let message = || OutgoingMessage::new("r", b"x".as_slice());
    drive!(
        runner,
        publisher.publish(message(), None),
        "the first leaves"
    )
    .expect("it leaves");
    let mut held = pin!(publisher.publish(message(), None));
    assert!(poll!(&mut held).is_pending());
    assert!(poll!(&mut runner).is_pending());

    let mut closing = pin!(connected.shutdown());
    let mut steps = 0;
    let (mut closed, mut refused) = (None, None);
    // The runner ends its run once the connection is shut down, so both callers are polled beside
    // it until they have their answers.
    while closed.is_none() || refused.is_none() {
        assert!(poll!(&mut runner).is_pending());
        if closed.is_none()
            && let Poll::Ready(output) = poll!(&mut closing)
        {
            closed = Some(output);
        }
        if refused.is_none()
            && let Poll::Ready(output) = poll!(&mut held)
        {
            refused = Some(output);
        }
        steps += 1;
        assert!(steps < STEPS, "the shutdown never gets through");
        tokio::task::yield_now().await;
    }
    closed.expect("answered").expect("the session ends cleanly");
    let refused = refused
        .expect("answered")
        .expect_err("it was never written");
    assert_eq!(refused.into_error(), MqttError::NotConnected);
}

#[tokio::test]
async fn a_connection_lost_before_a_suback_fails_the_subscription() {
    patient!(runner, server, connected);
    {
        let mut opening = pin!(MqttTopic::new("a").subscribe(&connected));
        assert!(poll!(&mut opening).is_pending());
        assert!(poll!(&mut runner).is_pending());
        assert_eq!(sent(&mut server).await.0, 0x82, "the SUBSCRIBE");
        drop(server);
        let refused = drive!(runner, opening, "the start fails").expect_err("no SUBACK came");
        assert_eq!(refused, MqttError::NotConnected);
    }
    let closed = drive!(runner, connected.shutdown(), "the shutdown answers");
    assert_eq!(
        closed.expect_err("the session was lost"),
        MqttError::Connection("the server closed the connection")
    );
}

/// A message as its bytes.
#[derive(Deserialized)]
struct Body<'a>(&'a [u8]);

#[subscriber(MqttTopic::new("a"))]
async fn take(body: &Body<'_>) -> HandlerOutcome {
    let _ = body.0;
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn app(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(broker, |b| b.include(take))
}

/// A lost connection ends the only stream of the app, which stops the app, and the control says
/// that the stream ended under it.
#[tokio::test(start_paused = true)]
async fn a_lost_connection_ends_the_streams_of_the_app() {
    static CONTROL: Control = Control::new();
    let (stream, mut server) = duplex(16 * 1024);
    let config = MqttConfig::new("mqtt://server:1883").client_id("ended");
    let (broker, runner) = MqttBroker::new(state(), config);
    let mut runner = pin!(runner.run(Wired(Some(stream))));
    let mut app = pin!(app(broker).run(&CONTROL));
    server
        .write_all(&[0x20, 3, 0, 0, 0])
        .await
        .expect("the CONNACK");

    /// Polls the runner and the app until `$done` holds.
    macro_rules! until {
        ($done:expr, $what:literal) => {{
            let mut steps = 0;
            while !$done {
                assert!(poll!(&mut runner).is_pending());
                assert!(matches!(poll!(&mut app), Poll::Pending), "the app runs");
                steps += 1;
                assert!(steps < 2_000, "{}", $what);
                tokio::task::yield_now().await;
            }
        }};
    }

    {
        let mut server_side = pin!(async {
            sent(&mut server).await;
            let (kind, body) = sent(&mut server).await;
            assert_eq!(kind, 0x82, "the SUBSCRIBE");
            server
                .write_all(&[0x90, 4, body[0], body[1], 0, 0])
                .await
                .expect("the SUBACK");
        });
        until!(poll!(&mut server_side).is_ready(), "the app subscribes");
    }
    until!(CONTROL.health() == Health::Running, "the app runs");
    assert!(!CONTROL.stream_ended(), "the stream is open");

    drop(server);
    let mut steps = 0;
    let ended = loop {
        assert!(poll!(&mut runner).is_pending());
        if let Poll::Ready(ended) = poll!(&mut app) {
            break ended;
        }
        steps += 1;
        assert!(steps < 2_000, "the app hears of the end");
        tokio::task::yield_now().await;
    };
    ended.expect("the app stops");
    assert!(CONTROL.stream_ended(), "the control hears of the end");
}
