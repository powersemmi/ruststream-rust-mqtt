//! The runner while it waits for an answer of the server: the order of the packets is the subject,
//! so each case runs against the stand.
//!
//! A subscription opened and not yet read is what every app has while its other subscriptions
//! open: no handler runs before the last SUBACK.

use core::pin::pin;
use core::time::Duration;
use std::collections::BTreeSet;

use ruststream::{AckError, ConnectedBroker, IncomingMessage, Settle, SubscriptionSource, nonzero};
use ruststream_rust_mqtt::{
    ConnectedMqttBroker, MqttFilter, MqttPublish, MqttSubscriber, MqttTopic, Qos,
};
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::support::{
    WAIT, connect, live_broker, next, open, publish, publisher_of, scripted_server, stand, topic,
};

async fn open_filter(connected: &ConnectedMqttBroker, filter: MqttFilter) -> MqttSubscriber {
    timeout(WAIT, filter.subscribe(connected))
        .await
        .expect("the subscription opens in time")
        .expect("the subscription opens")
}

/// The numbers of the deliveries up to the one that says `end`, each acknowledged.
async fn drain_to_end(subscriber: &mut MqttSubscriber) -> Vec<u32> {
    let mut numbers = Vec::new();
    loop {
        let delivery = next(subscriber).await;
        let number = <[u8; 4]>::try_from(delivery.payload()).map(u32::from_be_bytes);
        match delivery.ack().await {
            // A `QoS` 0 delivery has nothing to acknowledge.
            Ok(()) | Err(AckError::Unsupported) => {}
            Err(error) => panic!("the delivery acknowledges: {error}"),
        }
        match number {
            Ok(number) => numbers.push(number),
            Err(_) => return numbers,
        }
    }
}

/// A queue of `.buffer(20)` holds the nineteen deliveries the server sends before the second
/// SUBACK and the one after it, so none is dropped before the handler takes the first.
async fn keeps_all_twenty(
    source: impl SubscriptionSource<ConnectedMqttBroker, Subscriber = MqttSubscriber>,
) {
    let url = scripted_server("buffered/a", 19, 0);
    let receiver = connect(live_broker(&url)).await;
    let mut first = timeout(WAIT, source.subscribe(&receiver))
        .await
        .expect("the subscription opens in time")
        .expect("the subscription opens");
    let second = open(&receiver, "command", Qos::AtMostOnce).await;
    assert_eq!(
        drain_to_end(&mut first).await,
        (0..19).collect::<Vec<u32>>()
    );
    drop((first, second));
    receiver.shutdown().await.expect("the receiver ends");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filter_keeps_as_many_deliveries_as_its_buffer() {
    let filter = MqttFilter::new("buffered/+").qos(Qos::AtMostOnce);
    keeps_all_twenty(filter.buffer(nonzero!(20))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_topic_keeps_as_many_deliveries_as_its_buffer() {
    let topic = MqttTopic::new("buffered/a").qos(Qos::AtMostOnce);
    keeps_all_twenty(topic.buffer(nonzero!(20))).await;
}

/// A second subscription opens although the retained messages of the first are more than its
/// queue holds. At `QoS` 1 every one of them arrives; at `QoS` 0 the queue's worth does, and how
/// many more depends on how they land against the takes of the test.
async fn starts_with_retained(count: u32, qos: Qos) {
    let Some(url) = stand() else { return };
    let base = topic(&format!("retained-{count}-{qos:?}"));
    let sender = connect(live_broker(&url)).await;
    let retain = MqttPublish::default().qos(Qos::AtLeastOnce).retain(true);
    let keeper = publisher_of(&sender, retain).await;
    for index in 0..count {
        publish(&keeper, &format!("{base}/{index}"), &index.to_be_bytes()).await;
    }

    let receiver = connect(live_broker(&url)).await;
    let filter = MqttFilter::new(format!("{base}/+")).qos(qos);
    let mut first = open_filter(&receiver, filter).await;
    let second = open(&receiver, &format!("{base}-command"), qos).await;

    let publisher = publisher_of(&sender, MqttPublish::default().qos(Qos::AtLeastOnce)).await;
    // An `end` that finds the queue full is dropped like any `QoS` 0 delivery, so it is said
    // again until one gets in.
    let end = format!("{base}/end");
    let numbers = {
        let mut draining = pin!(drain_to_end(&mut first));
        loop {
            publish(&publisher, &end, b"end").await;
            if let Ok(numbers) = timeout(Duration::from_millis(200), &mut draining).await {
                break numbers;
            }
        }
    };
    if qos == Qos::AtMostOnce {
        assert!(
            (16..=count as usize).contains(&numbers.len()),
            "{} of {count} arrived",
            numbers.len()
        );
    } else {
        let arrived: BTreeSet<u32> = numbers.iter().copied().collect();
        assert_eq!(arrived, (0..count).collect::<BTreeSet<u32>>());
    }

    for index in 0..count {
        publish(&keeper, &format!("{base}/{index}"), b"").await;
    }
    drop((first, second));
    receiver.shutdown().await.expect("the receiver ends");
    sender.shutdown().await.expect("the sender ends");
}

macro_rules! retained_cases {
    ($($name:ident: $count:expr, $qos:expr;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            starts_with_retained($count, $qos).await;
        }
    )*};
}

retained_cases! {
    seventeen_retained_qos_0_messages_do_not_hold_the_start: 17, Qos::AtMostOnce;
    forty_retained_qos_0_messages_do_not_hold_the_start: 40, Qos::AtMostOnce;
    two_hundred_retained_qos_0_messages_do_not_hold_the_start: 200, Qos::AtMostOnce;
    seventeen_retained_qos_1_messages_arrive_and_the_start_goes_on: 17, Qos::AtLeastOnce;
    forty_retained_qos_1_messages_arrive_and_the_start_goes_on: 40, Qos::AtLeastOnce;
    two_hundred_retained_qos_1_messages_arrive_and_the_start_goes_on: 200, Qos::AtLeastOnce;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_opens_while_another_is_flooded() {
    let Some(url) = stand() else { return };
    let base = topic("flood");
    let receiver = connect(live_broker(&url)).await;
    let first = open(&receiver, &base, Qos::AtMostOnce).await;
    let sender = connect(live_broker(&url)).await;
    let publisher = publisher_of(&sender, MqttPublish::default().qos(Qos::AtMostOnce)).await;
    let flooded = base.clone();
    let (deep, is_deep) = oneshot::channel();
    let flood = tokio::spawn(async move {
        let mut deep = Some(deep);
        for sent in 0..u64::MAX {
            publish(&publisher, &flooded, b"flood").await;
            // Far past what the queue holds: the runner has met a full queue by now.
            if sent == 2_000
                && let Some(deep) = deep.take()
            {
                let _ = deep.send(());
            }
        }
    });
    is_deep.await.expect("the flood runs");
    let second = open(&receiver, &format!("{base}-command"), Qos::AtLeastOnce).await;
    flood.abort();
    drop((first, second));
    receiver.shutdown().await.expect("the receiver ends");
    sender.shutdown().await.expect("the sender ends");
}

/// `QoS` 1 deliveries past the queue's places enter it while the SUBACK is read, and reach the
/// handler whole and in the order they were sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qos_1_deliveries_arrive_in_order_around_a_second_subscription() {
    let Some(url) = stand() else { return };
    let base = topic("ordered");
    let receiver = connect(live_broker(&url)).await;
    let mut first = open(&receiver, &base, Qos::AtLeastOnce).await;
    let sender = connect(live_broker(&url)).await;
    let publisher = publisher_of(&sender, MqttPublish::default().qos(Qos::AtLeastOnce)).await;
    for index in 0..60u32 {
        publish(&publisher, &base, &index.to_be_bytes()).await;
    }
    let second = open(&receiver, &format!("{base}-command"), Qos::AtLeastOnce).await;
    publish(&publisher, &base, b"end").await;
    assert_eq!(
        drain_to_end(&mut first).await,
        (0..60).collect::<Vec<u32>>()
    );
    drop((first, second));
    receiver.shutdown().await.expect("the receiver ends");
    sender.shutdown().await.expect("the sender ends");
}

/// A full queue stops nothing: what finds no place in it is dropped, and what the server sent
/// after it arrives while the handler has taken nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_queue_drops_qos_0_and_the_reading_goes_on() {
    let Some(url) = stand() else { return };
    let base = topic("full");
    let receiver = connect(live_broker(&url)).await;
    let mut first = open(&receiver, &base, Qos::AtMostOnce).await;
    let mut second = open(&receiver, &format!("{base}-marker"), Qos::AtMostOnce).await;
    let sender = connect(live_broker(&url)).await;
    let publisher = publisher_of(&sender, MqttPublish::default().qos(Qos::AtMostOnce)).await;
    for index in 0..40u32 {
        publish(&publisher, &base, &index.to_be_bytes()).await;
    }
    publish(&publisher, &format!("{base}-marker"), b"marker").await;
    assert_eq!(next(&mut second).await.payload(), b"marker");
    // The first sixteen wait, and nothing of the rest.
    for index in 0..16u32 {
        assert_eq!(next(&mut first).await.payload(), index.to_be_bytes());
    }
    publish(&publisher, &base, b"end").await;
    assert_eq!(next(&mut first).await.payload(), b"end");
    drop((first, second));
    receiver.shutdown().await.expect("the receiver ends");
    sender.shutdown().await.expect("the sender ends");
}
