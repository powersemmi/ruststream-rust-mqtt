//! What the runner says when it drops a `QoS` 0 delivery: one line at the first drop of a wait,
//! and the total when the wait ends. A binary of its own, since the logger is the process's.

// The helpers are shared with the suite; this binary uses some of them.
#![allow(dead_code, unreachable_pub)]

mod support;

use std::sync::Mutex;

use ruststream::diagnostics::{LogLogger, Logger};
use ruststream::{ConnectedBroker, IncomingMessage, SubscriptionSource};
use ruststream_rust_mqtt::{MqttFilter, Qos};

use support::{connect, live_broker, next, open, scripted_server};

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
async fn a_wait_that_drops_says_so_once_and_sums_up() {
    log::set_logger(&Capture).expect("the only logger");
    log::set_max_level(log::LevelFilter::Info);
    <LogLogger as Logger>::select();

    let url = scripted_server("drops/a", 40, 0);
    let receiver = connect(live_broker(&url)).await;
    let mut first = MqttFilter::new("drops/+")
        .qos(Qos::AtMostOnce)
        .subscribe(&receiver)
        .await
        .expect("the subscription opens");
    let second = open(&receiver, "command", Qos::AtMostOnce).await;

    // The wait is over: the total is in the log.
    let lines = LINES.lock().expect("the lines").clone();
    let mut arrived = 0;
    while next(&mut first).await.payload() != b"end" {
        arrived += 1;
    }
    // The queue holds 16, and one more may have been set aside before the wait began.
    assert!((16..=17).contains(&arrived), "{arrived}");
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(
        lines[0].contains("drops/+") && lines[0].contains("16") && lines[0].contains(".buffer"),
        "{lines:?}"
    );
    assert!(
        lines[1].contains(&format!("dropped={}", 40 - arrived)),
        "{lines:?}"
    );

    drop((first, second));
    receiver.shutdown().await.expect("the receiver ends");
}
