//! What the log says when a session ends with publishes the server never acknowledged. A binary
//! of its own, since the logger is the process's.

// The helpers are shared with the suite; this binary uses some of them.
#![allow(dead_code, unreachable_pub)]

mod support;

use std::io::Write;
use std::sync::Mutex;

use ruststream::diagnostics::{LogLogger, Logger};
use ruststream::{ConnectedBroker, SubscriptionSource};
use ruststream_rust_mqtt::{MqttPublish, MqttTopic, Qos};
use tokio::time::timeout;

use support::{WAIT, connack, connect, live_broker, publish, publisher_of, read_packet, scripted};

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_publishes_left_without_an_answer_are_counted() {
    log::set_logger(&Capture).expect("the only logger");
    log::set_max_level(log::LevelFilter::Info);
    <LogLogger as Logger>::select();

    let url = scripted(|stream| {
        read_packet(stream)?;
        stream.write_all(&connack(60, 8))?;
        for _ in 0..3 {
            read_packet(stream)?;
        }
        // The SUBSCRIBE: the server goes without having answered anything.
        read_packet(stream)?;
        Ok(())
    });
    let connected = connect(live_broker(&url)).await;
    for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce, Qos::ExactlyOnce] {
        let publisher = publisher_of(&connected, MqttPublish::default().qos(qos)).await;
        publish(&publisher, "t", b"x").await;
    }
    let opened = timeout(WAIT, MqttTopic::new("t").subscribe(&connected))
        .await
        .expect("the subscription is answered in time");
    assert!(opened.is_err());
    // The runner has ended the session once the broker answers the shutdown.
    let _ = connected.shutdown().await;

    let lines = LINES.lock().expect("the lines").clone();
    assert!(
        lines.iter().any(|line| line.contains("unacknowledged=3")
            && line.contains("qos1=1")
            && line.contains("qos2=2")),
        "{lines:?}"
    );
}
