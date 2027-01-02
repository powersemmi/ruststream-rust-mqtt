//! The order of the deliveries a resumed session sends before the subscriptions are open.

use core::pin::pin;
use core::time::Duration;

use futures::{StreamExt, poll};
use ruststream::{Broker, IncomingMessage, Subscriber, SubscriptionSource};
use ruststream_rust_mqtt::{MqttBroker, MqttConfig, MqttTopic, Qos};
use tokio::io::{AsyncWriteExt, duplex};

use crate::support::{Wired, publish_packet, sent, state};

/// A resumed session's deliveries arrive before the subscriptions are opened. One that arrives
/// between a subscription joining and its SUBSCRIBE leaving comes after the ones held for it.
#[tokio::test]
async fn a_resumed_session_keeps_the_order_of_its_deliveries() {
    let (stream, mut server) = duplex(1024);
    let config = MqttConfig::new("mqtt://server:1883")
        .client_id("held")
        .persistent_session(Duration::from_secs(60));
    let (broker, runner) = MqttBroker::new(state::<8, 128, 2>(), config);
    let mut runner = pin!(runner.run(Wired(Some(stream))));
    let mut connecting = pin!(broker.connect());
    server
        .write_all(&[0x20, 3, 1, 0, 0])
        .await
        .expect("the CONNACK");
    server
        .write_all(&publish_packet("held", &[1], Some(1), b"held"))
        .await
        .expect("a delivery of the session");
    let connected = loop {
        assert!(poll!(&mut runner).is_pending());
        if let core::task::Poll::Ready(connected) = poll!(&mut connecting) {
            break connected.expect("the broker connects");
        }
    };
    for _ in 0..4 {
        assert!(poll!(&mut runner).is_pending());
    }

    let mut opening = pin!(
        MqttTopic::new("held")
            .qos(Qos::AtLeastOnce)
            .subscribe(&connected)
    );
    assert!(poll!(&mut opening).is_pending(), "no SUBACK yet");
    server
        .write_all(&publish_packet("held", &[1], Some(2), b"newer"))
        .await
        .expect("a newer delivery");
    for _ in 0..4 {
        assert!(poll!(&mut runner).is_pending());
    }

    let (kind, _) = sent(&mut server).await;
    assert_eq!(kind, 0x10, "the CONNECT");
    let (kind, body) = sent(&mut server).await;
    assert_eq!(kind, 0x82, "the SUBSCRIBE");
    server
        .write_all(&[0x90, 4, body[0], body[1], 0, 1])
        .await
        .expect("the SUBACK");
    assert!(poll!(&mut runner).is_pending());
    let mut subscriber = opening.await.expect("the subscription opens");

    let mut deliveries = pin!(subscriber.stream());
    for expected in ["held", "newer"] {
        let delivery = deliveries
            .next()
            .await
            .expect("a delivery")
            .expect("no error");
        assert_eq!(delivery.payload(), expected.as_bytes());
    }
}
