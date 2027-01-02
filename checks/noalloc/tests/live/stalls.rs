//! The runner against the stand while deliveries pile up and an answer of the server is awaited:
//! retained messages and floods before a second subscription, and replies under a flood.

use core::pin::pin;
use core::time::Duration;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use futures::StreamExt;
use ruststream::{ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Settle};
use ruststream_rust_mqtt::{MqttFilter, MqttPublish, Qos};
use tokio::time::timeout;

use crate::support::{
    WAIT, connect, leak, live_broker, next_if_any, open, open_source, publish, publisher_of, stand,
    topic,
};

/// A second subscription opens although the retained messages of the first are more than the
/// memory holds. At `QoS` 1 every one of them arrives.
async fn starts_with_retained(count: u32, qos: Qos, name: &str) {
    let Some(url) = stand() else { return };
    let base = topic(name);
    let sender = connect(live_broker(&url)).await;
    let retained = publisher_of(
        &sender,
        MqttPublish::default().qos(Qos::AtLeastOnce).retain(true),
    )
    .await;
    for index in 0..count {
        publish(&retained, &format!("{base}/{index}"), &index.to_be_bytes()).await;
    }
    let receiver = connect(live_broker(&url)).await;
    let filter = MqttFilter::new(leak(format!("{base}/+"))).qos(qos);
    let mut first = open_source(&receiver, filter).await;
    let second = open(&receiver, leak(format!("{base}-command")), Qos::AtLeastOnce).await;

    let mut arrived = Vec::new();
    while let Some(delivery) = next_if_any(&mut first).await {
        arrived.push(u32::from_be_bytes(
            delivery.payload().try_into().expect("four bytes"),
        ));
        let _ = delivery.ack().await;
    }
    arrived.sort_unstable();
    if qos == Qos::AtLeastOnce {
        assert_eq!(arrived, (0..count).collect::<Vec<u32>>());
    } else {
        assert!(!arrived.is_empty(), "some of them arrive");
    }
    for index in 0..count {
        publish(&retained, &format!("{base}/{index}"), b"").await;
    }
    drop((first, second));
    receiver.shutdown().await.expect("the receiver ends");
    sender.shutdown().await.expect("the sender ends");
}

macro_rules! retained {
    ($name:ident, $count:literal, $qos:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            starts_with_retained($count, $qos, stringify!($name)).await;
        }
    };
}

retained!(four_retained_qos_0, 4, Qos::AtMostOnce);
retained!(five_retained_qos_0, 5, Qos::AtMostOnce);
retained!(forty_retained_qos_0, 40, Qos::AtMostOnce);
retained!(four_retained_qos_1, 4, Qos::AtLeastOnce);
retained!(five_retained_qos_1, 5, Qos::AtLeastOnce);
retained!(forty_retained_qos_1, 40, Qos::AtLeastOnce);

/// A publisher flooding `topic` at `QoS` 0 on a connection of its own until told to stop.
fn flood(url: String, topic: &'static str, stop: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let sender = connect(live_broker(&url)).await;
        let publisher = publisher_of(&sender, MqttPublish::default()).await;
        while !stop.load(Ordering::Relaxed) {
            publish(&publisher, topic, &[0; 64]).await;
        }
        sender.shutdown().await.expect("the flooding sender ends");
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_opens_while_another_is_flooded_without_a_heap() {
    let Some(url) = stand() else { return };
    let flooded = topic("flooded");
    let receiver = connect(live_broker(&url)).await;
    let first = open(&receiver, flooded, Qos::AtMostOnce).await;
    let stop = Arc::new(AtomicBool::new(false));
    let flooding = flood(url, flooded, Arc::clone(&stop));
    // The memory is full before the second SUBSCRIBE leaves.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let second = open(&receiver, topic("flooded-command"), Qos::AtLeastOnce).await;
    stop.store(true, Ordering::Relaxed);
    flooding.await.expect("the flood ends");
    drop((first, second));
    receiver.shutdown().await.expect("the receiver ends");
}

/// Replies at `QoS` 1 to a flood go on past the window of identifiers, while the memory is full:
/// the runner reads on for the PUBACK a publisher waits for.
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn replies_under_a_flood(workers: usize, name: &str) {
    let Some(url) = stand() else { return };
    let flooded = topic(name);
    let receiver = connect(live_broker(&url)).await;
    let mut requests = open(&receiver, flooded, Qos::AtMostOnce).await;
    let reply = publisher_of(&receiver, MqttPublish::default().qos(Qos::AtLeastOnce)).await;
    let stop = Arc::new(AtomicBool::new(false));
    let flooding = flood(url, flooded, Arc::clone(&stop));
    let answered = AtomicU32::new(0);
    let replies = leak(format!("{flooded}-replies"));
    {
        let (reply, answered) = (&reply, &answered);
        let deliveries = pin!(ruststream::Subscriber::stream(&mut requests));
        timeout(
            WAIT,
            deliveries
                .take(200)
                .for_each_concurrent(workers, |delivery| async move {
                    let delivery = delivery.expect("no error");
                    let payload: &[u8] = delivery.payload();
                    reply
                        .publish(OutgoingMessage::new(replies, payload), None)
                        .await
                        .expect("the reply leaves");
                    answered.fetch_add(1, Ordering::Relaxed);
                }),
        )
        .await
        .unwrap_or_else(|_| panic!("{} replies left", answered.load(Ordering::Relaxed)));
    }
    assert_eq!(answered.load(Ordering::Relaxed), 200);
    stop.store(true, Ordering::Relaxed);
    // The flood's broker and this one are served while the other winds down.
    while next_if_any(&mut requests).await.is_some() {}
    flooding.await.expect("the flood ends");
    drop(requests);
    receiver.shutdown().await.expect("the receiver ends");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_worker_replies_past_the_window_under_a_flood() {
    replies_under_a_flood(1, "replies-one").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_workers_reply_past_the_window_under_a_flood() {
    replies_under_a_flood(2, "replies-two").await;
}
