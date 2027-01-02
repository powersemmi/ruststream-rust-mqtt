//! A batch handler of a device service with a heap publishes through an `Out` slot for every
//! delivery it borrows.

use core::time::Duration;

use embassy_time::Timer;
use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts, Out};
use ruststream::testing::embedded::TestApp;
use ruststream::{
    Deserialized, OutSlot, Outgoing, Publisher, Serialized, Subscriber, nonzero, subscriber,
};
use ruststream_rust_mqtt::MqttSubscriber;
use ruststream_rust_mqtt::prelude::*;

// The subscription delivers batches itself, so the core refuses `Buffered` over it.
const _: () = assert!(<MqttSubscriber as Subscriber>::DELIVERS_BATCHES);

/// A job as its bytes, borrowed from the delivery.
#[derive(Deserialized)]
struct Job<'a>(&'a [u8]);

/// What the test publishes, to the destination it names.
#[derive(Outgoing, Serialized)]
struct Sent(&'static [u8]);

/// The acknowledgement a device sends for one job: the job's bytes, on the topic it names.
#[derive(Outgoing, Serialized)]
#[outgoing(name = "jobs/done")]
struct Done(Vec<u8>);

/// The slot acknowledgements leave through.
#[derive(OutSlot)]
#[publishes(Done)]
struct Acks;

fn broker() -> MqttBroker {
    let (broker, _runner) =
        MqttBroker::new(MqttConfig::new("192.168.1.10:1883").client_id("batcher-1"));
    broker
}

/// Acknowledges every job of the batch through the slot, then holds the batch for a second, so
/// the deliveries that arrive meanwhile wait for the next one.
#[subscriber(MqttTopic::new("jobs/acked"))]
async fn on_acked_jobs(jobs: &[Job<'_>], Out(acks): Out<impl Publisher, Acks>) -> HandlerOutcome {
    for job in jobs {
        if acks.message(&Done(job.0.to_vec())).publish().await.is_err() {
            return HandlerOutcome::retry();
        }
    }
    Timer::after_secs(1).await;
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn acked_batch_app(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(broker, |b| {
        b.include(on_acked_jobs.batch(nonzero!(4)))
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
