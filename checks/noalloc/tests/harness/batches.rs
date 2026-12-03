//! Batches of the device variant: the deliveries waiting when a batch starts reach the handler
//! together, whole and in the order the server sent them, and the slot is ready for the next one.

use core::time::Duration;

use embassy_time::Timer;
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts};
use ruststream::testing::embedded::TestApp;
use ruststream::{Deserialized, Outgoing, Serialized, subscriber};
use ruststream_rust_mqtt::prelude::*;

use crate::support::state;

/// A job as its bytes, borrowed from the receive buffer.
#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

/// What the test publishes, to the destination it names.
#[derive(Outgoing, Serialized)]
struct Sent(&'static [u8]);

/// The broker with the default memory: four receive buffers.
fn broker() -> MqttBroker {
    let (broker, _runner) = MqttBroker::new(
        state(),
        MqttConfig::new("192.168.1.10:1883").client_id("batcher-1"),
    );
    broker
}

/// Holds each batch for a second, so the deliveries that arrive meanwhile wait for the next one.
#[subscriber(MqttTopic::new("jobs/batch"))]
async fn on_jobs(jobs: &[Job<'_>]) -> HandlerOutcome {
    let _ = jobs.iter().map(|job| job.0.len()).sum::<usize>();
    Timer::after_secs(1).await;
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn batch_app(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(broker, |b| b.include(on_jobs.batch::<4>()))
}

#[test]
fn the_deliveries_waiting_for_a_batch_reach_the_handler_whole_and_in_order() {
    embassy_futures::block_on(async {
        let tb = TestApp::start(batch_app(broker()))
            .await
            .expect("the app starts");
        let mqtt = tb.broker::<MqttBroker>();
        // The first delivery starts a batch alone; the next three wait while it is handled.
        for payload in [b"a", b"b", b"c", b"d"] {
            mqtt.message(&Sent(payload))
                .to("jobs/batch")
                .publish()
                .await
                .expect("the harness publishes");
        }

        tb.advance(Duration::from_secs(1))
            .await
            .expect("the clock moves");
        tb.advance(Duration::from_secs(1))
            .await
            .expect("the clock moves");

        let calls = mqtt.subscriber("jobs/batch").assert_called(2);
        assert_eq!(
            calls.batches_raw(),
            [vec![&b"a"[..]], vec![&b"b"[..], &b"c"[..], &b"d"[..]]]
        );
        tb.shutdown().await.expect("the app stops");
    });
}
