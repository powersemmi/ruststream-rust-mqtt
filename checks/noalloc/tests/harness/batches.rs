//! Batches of the device variant: the deliveries waiting when a batch starts reach the handler
//! together, whole and in the order the server sent them, the slot is ready for the next one, and
//! a batch handler publishes through an `Out` slot for every delivery it borrows.

use core::time::Duration;

use embassy_time::Timer;
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, Out};
use ruststream::testing::embedded::TestApp;
use ruststream::{Deserialized, OutSlot, Outgoing, Publisher, Serialized, Subscriber, subscriber};
use ruststream_rust_mqtt::MqttSubscriber;
use ruststream_rust_mqtt::prelude::*;

use crate::support::state;

// The subscription delivers batches itself, so the core refuses `Buffered` over it.
const _: () = assert!(<MqttSubscriber as Subscriber>::DELIVERS_BATCHES);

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

/// The acknowledgement a device sends for one job: the job's one-byte id, on the topic it names.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "jobs/done")]
struct Done([u8; 1]);

/// The slot acknowledgements leave through.
#[derive(OutSlot)]
#[publishes(Done)]
struct Acks;

/// Acknowledges every job of the batch through the slot, reading each id from the borrowed bytes.
#[subscriber(MqttTopic::new("jobs/acked"))]
async fn on_acked_jobs(jobs: &[Job<'_>], Out(acks): Out<impl Publisher, Acks>) -> HandlerOutcome {
    for job in jobs {
        if acks.message(&Done([job.0[0]])).publish().await.is_err() {
            return HandlerOutcome::retry();
        }
    }
    Timer::after_secs(1).await;
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn acked_batch_app(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(broker, |b| {
        b.include(on_acked_jobs.batch::<4>())
            .out(Acks, MqttPublish::default())
    })
}

#[test]
fn a_batch_handler_publishes_through_its_slot_for_every_delivery() {
    embassy_futures::block_on(async {
        let tb = TestApp::start(acked_batch_app(broker()))
            .await
            .expect("the app starts");
        let mqtt = tb.broker::<MqttBroker>();
        for payload in [b"a", b"b", b"c", b"d"] {
            mqtt.message(&Sent(payload))
                .to("jobs/acked")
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

        let acks = tb.out::<Acks>().assert_called(4);
        assert_eq!(
            acks.messages()
                .iter()
                .map(|ack| ack.payload().to_vec())
                .collect::<Vec<_>>(),
            [b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()],
        );
        mqtt.subscriber("jobs/acked")
            .assert_called(2)
            .settled(HandlerOutcome::ack());
        tb.shutdown().await.expect("the app stops");
    });
}
