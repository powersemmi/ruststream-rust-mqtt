//! A refused SUBACK behind a backlog, from a server written out packet by packet: the answer is
//! what is under test, and the stand's mosquitto grants what its listeners accept.

use ruststream::SubscriptionSource;
use ruststream_rust_mqtt::{MqttError, MqttTopic, Qos};
use tokio::time::timeout;

use crate::support::{WAIT, connect, live_broker, open, scripted_server};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_suback_behind_a_backlog_still_fails_the_subscription() {
    // Not authorized, behind more deliveries than the first subscription holds.
    let url = scripted_server("a", 40, 0x87);
    let connected = connect(live_broker(&url)).await;
    let first = open(&connected, "a", Qos::AtMostOnce).await;
    let refused = timeout(
        WAIT,
        MqttTopic::new("b")
            .qos(Qos::AtMostOnce)
            .subscribe(&connected),
    )
    .await
    .expect("the refusal is read");
    assert!(
        matches!(refused, Err(MqttError::Subscribe { .. })),
        "{refused:?}"
    );
    drop(first);
}
