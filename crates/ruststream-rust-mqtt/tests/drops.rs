//! What the runner says when it drops a `QoS` 0 delivery: one line at the first drop of a
//! session, the sum each time it has doubled, and the rest when the session ends. A binary of its own, since the logger is the process's.

// The helpers are shared with the suite; this binary uses some of them.
#![allow(dead_code, unreachable_pub)]

mod support;

use core::num::NonZeroUsize;
use std::io::Write;
use std::sync::Mutex;

use ruststream::diagnostics::{LogLogger, Logger};
use ruststream::{ConnectedBroker, IncomingMessage, SubscriptionSource};
use ruststream_rust_mqtt::{MqttFilter, Qos};
use tokio::time::timeout;

use support::{WAIT, connack, connect, delivery, live_broker, next, open, read_packet, scripted};

static LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Capture;

impl log::Log for Capture {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        if record.target() == "ruststream::rust_mqtt" {
            LINES
                .lock()
                .expect("the lines")
                .push(record.args().to_string());
        }
    }

    fn flush(&self) {}
}

/// The lines of one session whose subscription, with a queue of one, drops `dropped` deliveries.
async fn lines_of_a_session_that_drops(dropped: u8) -> Vec<String> {
    let url = scripted(move |stream| {
        read_packet(stream)?;
        stream.write_all(&connack(60, 32))?;
        for _ in 0..2 {
            let (_, body) = read_packet(stream)?;
            stream.write_all(&[0x90, 4, body[0], body[1], 0, 0])?;
        }
        // One fills the queue, and the rest find it full. The second subscription's delivery
        // follows them.
        for _ in 0..=dropped {
            stream.write_all(&delivery("drops/a", b"x"))?;
        }
        let mut marker = delivery("command", b"end");
        marker[13] = 2;
        stream.write_all(&marker)?;
        while read_packet(stream).is_ok() {}
        Ok(())
    });
    LINES.lock().expect("the lines").clear();
    let receiver = connect(live_broker(&url)).await;
    let first = MqttFilter::new("drops/+")
        .qos(Qos::AtMostOnce)
        .buffer(NonZeroUsize::MIN)
        .subscribe(&receiver)
        .await
        .expect("the subscription opens");
    let mut second = open(&receiver, "command", Qos::AtMostOnce).await;
    assert_eq!(next(&mut second).await.payload(), b"end");
    drop((first, second));
    timeout(WAIT, receiver.shutdown())
        .await
        .expect("the shutdown ends")
        .expect("the receiver ends");
    LINES.lock().expect("the lines").clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_that_drops_says_so_at_once_then_as_the_sum_doubles_and_at_its_end() {
    log::set_logger(&Capture).expect("the only logger");
    log::set_max_level(log::LevelFilter::Info);
    <LogLogger as Logger>::select();

    for (dropped, sums) in [
        (1, &[][..]),
        (2, &[2]),
        (3, &[2, 3]),
        (4, &[2, 4]),
        (9, &[2, 4, 8, 9]),
    ] {
        let lines = lines_of_a_session_that_drops(dropped).await;
        assert_eq!(lines.len(), 1 + sums.len(), "{dropped} dropped: {lines:?}");
        assert!(
            lines[0].contains("drops/+")
                && lines[0].contains("size=1")
                && lines[0].contains(".buffer"),
            "{lines:?}"
        );
        for (line, sum) in lines[1..].iter().zip(sums) {
            assert!(line.contains(&format!("dropped={sum}")), "{lines:?}");
        }
    }
}
