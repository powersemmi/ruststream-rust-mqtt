//! A delivery that waits for a place is handed out once the place is free: a subscription is looked
//! at for as long as its queue holds something, whichever order the app looks at them in.
//!
//! The app runs as tasks of its own, each polled only when it is woken, which is what a lost wake
//! shows under.

use core::time::Duration;

use ruststream::runtime::{Control, EmbeddedApp, HandlerOutcome, Mounts};
use ruststream::{Deserialized, subscriber};
use ruststream_rust_mqtt::{MqttBroker, MqttConfig, MqttTopic};
use tokio::io::{AsyncWriteExt, DuplexStream, duplex};
use tokio::sync::Notify;
use tokio::task::{LocalSet, spawn_local, yield_now};
use tokio::time::timeout;

use crate::support::{Wired, publish_packet, sent, state};

/// The handler of `a` is in it.
static HELD: Notify = Notify::const_new();
/// Lets the handler of `a` end.
static LET_GO: Notify = Notify::const_new();
/// The handler of `b` got its delivery.
static TOLD: Notify = Notify::const_new();

/// A message as its bytes.
#[derive(Deserialized)]
struct Body<'a>(&'a [u8]);

#[subscriber(MqttTopic::new("a"))]
async fn hold(body: &Body<'_>) -> HandlerOutcome {
    let _ = body.0;
    HELD.notify_one();
    LET_GO.notified().await;
    HandlerOutcome::ack()
}

#[subscriber(MqttTopic::new("b"))]
async fn one(body: &Body<'_>) -> HandlerOutcome {
    let _ = body.0;
    TOLD.notify_one();
    HandlerOutcome::ack()
}

#[ruststream::app(runtime = embassy)]
fn a_then_b(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(broker, |b| b.include(hold).include(one))
}

#[ruststream::app(runtime = embassy)]
fn b_then_a(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(broker, |b| b.include(one).include(hold))
}

/// Lets the tasks run until none has anything left to do.
async fn settle() {
    for _ in 0..64 {
        yield_now().await;
    }
}

/// The server's side of the start: the CONNACK, and a SUBACK for each of the two subscriptions.
async fn serve(server: &mut DuplexStream) {
    server
        .write_all(&[0x20, 3, 0, 0, 0])
        .await
        .expect("the CONNACK");
    sent(server).await;
    for _ in 0..2 {
        let (kind, body) = sent(server).await;
        assert_eq!(kind, 0x82, "the SUBSCRIBE");
        server
            .write_all(&[0x90, 4, body[0], body[1], 0, 0])
            .await
            .expect("the SUBACK");
    }
}

/// A delivery for `b` arrives while the handler of `a` holds the one `QoS` 0 place, and then the
/// place is let go, with the connection lost in between where `lost`. Says what never happened.
macro_rules! scenario {
    ($app:ident, $lost:literal) => {{
        let (stream, mut server) = duplex(16 * 1024);
        let config = MqttConfig::new("mqtt://server:1883")
            .client_id("told")
            .keep_alive(Duration::ZERO);
        let (broker, runner) = MqttBroker::new(state(), config);
        let control: &'static Control = Box::leak(Box::new(Control::new()));
        let local = LocalSet::new();
        local
            .run_until(async move {
                spawn_local(runner.run(Wired(Some(stream))));
                let app = spawn_local($app(broker).run(control));
                serve(&mut server).await;
                settle().await;
                let deliver = publish_packet("a", &[], None, b"1");
                server.write_all(&deliver).await.expect("a delivery");
                HELD.notified().await;
                let deliver = publish_packet("b", &[], None, b"2");
                server.write_all(&deliver).await.expect("a delivery");
                settle().await;
                if $lost {
                    drop(server);
                    settle().await;
                    LET_GO.notify_one();
                    // The clock is paused, so this runs out once nothing else can happen.
                    timeout(Duration::from_secs(60), app).await.is_ok()
                } else {
                    LET_GO.notify_one();
                    timeout(Duration::from_secs(60), TOLD.notified())
                        .await
                        .is_ok()
                }
            })
            .await
    }};
}

#[tokio::test(start_paused = true)]
async fn a_delivery_that_waited_for_a_place_is_handed_out_in_either_order() {
    let mut missed = Vec::new();
    macro_rules! case {
        ($app:ident, $lost:literal) => {
            if !scenario!($app, $lost) {
                missed.push((stringify!($app), $lost));
            }
        };
    }
    case!(a_then_b, false);
    case!(b_then_a, false);
    case!(a_then_b, true);
    case!(b_then_a, true);
    assert!(
        missed.is_empty(),
        "what `b` waited for never came, as (app, connection lost): {missed:?}"
    );
}
