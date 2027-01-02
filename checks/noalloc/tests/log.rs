//! What the runner says in the log: the drops of `QoS` 0 deliveries (one line at the first drop,
//! the total each time it has doubled, and the rest when the session ends), and the publishes a session leaves unacknowledged. A binary
//! of its own, since the logger is the process's.

// The helpers are shared with the suite; this binary uses some of them.
#![allow(dead_code, unreachable_pub)]

mod support;

use core::pin::pin;
use std::cell::RefCell;
use std::sync::Once;

use futures::poll;
use ruststream::diagnostics::{LogLogger, Logger};
use ruststream::{Broker, OutgoingMessage, PublishPolicy, Publisher, SubscriptionSource};
use ruststream_rust_mqtt::{MqttBroker, MqttConfig, MqttPublish, MqttTopic, Qos};
use tokio::io::{AsyncWriteExt, duplex};

use support::{Wired, publish_packet, sent, state};

thread_local! {
    // Each test drives its runner on its own thread, so each reads its own lines.
    static LINES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Installs the process's logger, once, and gives the lines of the test's own thread.
fn capture() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        log::set_logger(&Capture).expect("the only logger");
        log::set_max_level(log::LevelFilter::Info);
        <LogLogger as Logger>::select();
    });
}

struct Capture;

impl log::Log for Capture {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        if record.target() == "ruststream::rust_mqtt" {
            LINES.with_borrow_mut(|lines| lines.push(record.args().to_string()));
        }
    }

    fn flush(&self) {}
}

/// Polls the runner beside `$future` until the future is ready.
macro_rules! drive {
    ($runner:ident, $future:expr) => {{
        let mut future = pin!($future);
        let mut steps = 0;
        loop {
            assert!(poll!(&mut $runner).is_pending());
            if let core::task::Poll::Ready(output) = poll!(&mut future) {
                break output;
            }
            steps += 1;
            assert!(steps < 2_000, "the step never ends");
            tokio::task::yield_now().await;
        }
    }};
}

/// The lines of one session whose only subscription drops `drops` deliveries before the
/// connection is lost.
async fn drop_lines(drops: u8) -> Vec<String> {
    LINES.with_borrow_mut(Vec::clear);
    let (stream, mut server) = duplex(16 * 1024);
    let config = MqttConfig::new("mqtt://server:1883").client_id("drops");
    let (broker, runner) = MqttBroker::new(state::<4, 128, 2>(), config);
    let mut runner = pin!(runner.run(Wired(Some(stream))));
    server
        .write_all(&[0x20, 3, 0, 0, 0])
        .await
        .expect("the CONNACK");
    let connected = drive!(runner, broker.connect()).expect("the broker connects");
    sent(&mut server).await;

    let mut opening = pin!(MqttTopic::new("a").subscribe(&connected));
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    let (_, body) = sent(&mut server).await;
    server
        .write_all(&[0x90, 4, body[0], body[1], 0, 0])
        .await
        .expect("the SUBACK");
    let subscriber = drive!(runner, opening).expect("the subscription opens");
    // Three have a buffer beside the reader's.
    for number in 0..3 + drops {
        server
            .write_all(&publish_packet("a", &[1], None, &[number]))
            .await
            .expect("a delivery");
    }
    for _ in 0..64 {
        assert!(poll!(&mut runner).is_pending());
        tokio::task::yield_now().await;
    }
    drop(server);
    for _ in 0..8 {
        assert!(poll!(&mut runner).is_pending());
    }
    drop(subscriber);
    LINES.with_borrow(|lines| {
        lines
            .iter()
            .filter(|line| line.contains("dropped"))
            .cloned()
            .collect()
    })
}

#[tokio::test]
async fn drops_are_said_at_the_first_each_doubling_and_the_end_of_the_session() {
    capture();

    for (drops, sums) in [
        (1, &[][..]),
        (2, &[2]),
        (3, &[2, 3]),
        (4, &[2, 4]),
        (9, &[2, 4, 8, 9]),
    ] {
        let lines = drop_lines(drops).await;
        assert!(
            lines[0].contains("filter=a")
                && lines[0].contains("bytes=1")
                && lines[0].contains("messages=4"),
            "{lines:?}"
        );
        let said: Vec<_> = lines[1..]
            .iter()
            .map(|line| line.split("dropped=").nth(1).expect("a sum").to_owned())
            .collect();
        let expected: Vec<_> = sums.iter().map(ToString::to_string).collect();
        assert_eq!(said, expected, "{drops} drops: {lines:?}");
    }
}

#[tokio::test]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_lost_session_counts_the_publishes_left_unacknowledged() {
    capture();

    let (stream, mut server) = duplex(16 * 1024);
    let config = MqttConfig::new("mqtt://server:1883").client_id("unacknowledged");
    let (broker, runner) = MqttBroker::new(state::<4, 128, 2>(), config);
    let mut runner = pin!(runner.run(Wired(Some(stream))));
    server
        .write_all(&[0x20, 3, 0, 0, 0])
        .await
        .expect("the CONNACK");
    let connected = drive!(runner, broker.connect()).expect("the broker connects");
    sent(&mut server).await;

    for qos in [
        Qos::AtMostOnce,
        Qos::AtLeastOnce,
        Qos::AtLeastOnce,
        Qos::ExactlyOnce,
    ] {
        let publisher = MqttPublish::default()
            .qos(qos)
            .pair(&connected)
            .await
            .expect("the policy pairs");
        drive!(
            runner,
            publisher.publish(OutgoingMessage::new("r", b"x".as_slice()), None)
        )
        .expect("it leaves");
        sent(&mut server).await;
    }
    drop(server);
    for _ in 0..4 {
        assert!(poll!(&mut runner).is_pending());
    }

    let lines = LINES.with_borrow(Clone::clone);
    let left: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("unacknowledged="))
        .collect();
    assert_eq!(left.len(), 1, "{lines:?}");
    assert!(
        left[0].contains("unacknowledged=3")
            && left[0].contains("qos1=2")
            && left[0].contains("qos2=1"),
        "{lines:?}"
    );
}
