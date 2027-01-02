//! The limit on an awaited answer: the session ends once the server has sent none for the
//! keep-alive interval in force. The clock is tokio's, paused, so no test waits it out.

use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use futures::poll;
use ruststream::{
    Broker, ConnectedBroker, OutgoingMessage, PublishPolicy, Publisher, Subscribe,
    SubscriptionSource,
};
use ruststream_rust_mqtt::{
    Awaited, ConnectedMqttBroker, MqttBroker, MqttConfig, MqttError, MqttPublish, MqttPublisher,
    MqttTopic, Qos,
};
use tokio::io::{AsyncWriteExt, DuplexStream, duplex};
use tokio::time::advance;

use super::waits::STEPS;
use crate::support::{Wired, publish_packet, sent, state};

const MINUTE: Duration = Duration::from_secs(60);

/// A CONNACK that grants the receive maximum `receive`.
fn connack(receive: u8) -> Vec<u8> {
    vec![0x20, 6, 0, 0, 3, 0x21, 0, receive]
}

/// A broker connected over a stream in memory: its runner, the server's end, and the handle.
macro_rules! connect {
    ($config:expr, $connack:expr => $runner:ident, $server:ident, $connected:ident) => {
        let (stream, mut $server) = duplex(16 * 1024);
        let (broker, runner) = MqttBroker::new(state::<4, 128, 4>(), $config);
        let mut $runner = pin!(runner.run(Wired(Some(stream))));
        $server.write_all(&$connack).await.expect("the CONNACK");
        let $connected =
            drive!($runner, broker.connect(), "the broker connects").expect("the broker connects");
        let (kind, _) = sent(&mut $server).await;
        assert_eq!(kind, 0x10, "the CONNECT");
    };
}

fn config() -> MqttConfig {
    MqttConfig::new("mqtt://server:1883").client_id("deadline")
}

/// Moves the clock on and lets the runner see it.
macro_rules! after {
    ($runner:ident, $seconds:expr) => {{
        advance(Duration::from_secs($seconds)).await;
        for _ in 0..8 {
            assert!(poll!(&mut $runner).is_pending());
            tokio::task::yield_now().await;
        }
    }};
}

/// Starts a subscription to `a`, its SUBSCRIBE sent and unanswered.
macro_rules! unanswered {
    ($runner:ident, $server:ident, $connected:ident => $opening:ident) => {
        let mut $opening = pin!(MqttTopic::new("a").subscribe(&$connected));
        assert!(poll!(&mut $opening).is_pending());
        assert!(poll!(&mut $runner).is_pending());
        assert_eq!(sent(&mut $server).await.0, 0x82, "the SUBSCRIBE");
    };
}

async fn publisher(
    connected: &ConnectedMqttBroker<4, 128, 4>,
    qos: Qos,
) -> MqttPublisher<4, 128, 4> {
    MqttPublish::default()
        .qos(qos)
        .pair(connected)
        .await
        .expect("the policy pairs")
}

macro_rules! message {
    () => {
        OutgoingMessage::new("r", b"x".as_slice())
    };
}

/// Grants the SUBSCRIBE that is on the wire.
async fn grant(server: &mut DuplexStream) {
    let (kind, body) = sent(server).await;
    assert_eq!(kind, 0x82, "the SUBSCRIBE");
    server
        .write_all(&[0x90, 4, body[0], body[1], 0, 0])
        .await
        .expect("the SUBACK");
}

const NO_SUBACK: MqttError = MqttError::NoAnswer {
    awaited: Awaited::Suback { filter: Some("a") },
    waited: MINUTE,
};

const NO_ACKNOWLEDGEMENT: MqttError = MqttError::NoAnswer {
    awaited: Awaited::Acknowledgement,
    waited: MINUTE,
};

const NOT_SENT: MqttError = MqttError::NotSent("the mqtt server sent no answer");

#[tokio::test(start_paused = true)]
async fn a_subscribe_without_an_answer_ends_the_session() {
    connect!(config(), connack(8) => runner, server, connected);
    {
        unanswered!(runner, server, connected => opening);
        after!(runner, 59);
        assert!(poll!(&mut opening).is_pending());
        after!(runner, 2);
        let error = drive!(runner, opening, "the start fails").expect_err("no SUBACK came");
        assert_eq!(error, NO_SUBACK);
        assert_eq!(
            error.to_string(),
            "mqtt: the server sent no SUBACK for \"a\" within 60s"
        );
    }
    let ended = drive!(runner, connected.shutdown(), "the shutdown answers");
    assert_eq!(ended.expect_err("the session was lost"), NO_SUBACK);
}

/// A filter named at run time is not held by the error.
#[tokio::test(start_paused = true)]
async fn a_subscription_named_at_run_time_reports_the_suback_alone() {
    connect!(config(), connack(8) => runner, server, connected);
    let mut opening = pin!(connected.subscribe("a"));
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    assert_eq!(sent(&mut server).await.0, 0x82, "the SUBSCRIBE");
    after!(runner, 61);
    let error = drive!(runner, opening, "the start fails").expect_err("no SUBACK came");
    assert_eq!(
        error.to_string(),
        "mqtt: the server sent no SUBACK within 60s"
    );
}

/// Each SUBSCRIBE counts from its own sending, and deliveries do not extend its wait.
#[tokio::test(start_paused = true)]
async fn a_subscribe_counts_from_its_own_sending_whatever_arrives() {
    connect!(config(), connack(8) => runner, server, connected);
    let mut first = pin!(
        MqttTopic::new("b")
            .qos(Qos::AtMostOnce)
            .subscribe(&connected)
    );
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut runner).is_pending());
    after!(runner, 50);
    grant(&mut server).await;
    let _first = drive!(runner, first, "the subscription opens").expect("it opens");
    unanswered!(runner, server, connected => opening);
    after!(runner, 30);
    server
        .write_all(&publish_packet("b", &[1], None, &[0]))
        .await
        .expect("a delivery");
    after!(runner, 29);
    assert!(poll!(&mut opening).is_pending());
    after!(runner, 2);
    let error = drive!(runner, opening, "the start fails").expect_err("no SUBACK came");
    assert_eq!(error, NO_SUBACK);
}

/// The wait is the oldest SUBSCRIBE's, whichever of the later ones the server has answered since.
#[tokio::test(start_paused = true)]
async fn the_oldest_unanswered_subscribe_is_the_one_timed() {
    connect!(config(), connack(8) => runner, server, connected);
    let mut first = pin!(connected.subscribe("first"));
    let mut second = pin!(MqttTopic::new("a").subscribe(&connected));
    let mut third = pin!(connected.subscribe("third"));
    // One send buffer takes the SUBSCRIBEs in turn, so each leaves after the one before it.
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut second).is_pending());
    assert!(poll!(&mut third).is_pending());
    after!(runner, 0);
    let (_, answered) = sent(&mut server).await;
    assert!(poll!(&mut second).is_pending());
    after!(runner, 0);
    assert_eq!(sent(&mut server).await.0, 0x82, "the second SUBSCRIBE");
    assert!(poll!(&mut third).is_pending());
    after!(runner, 0);
    assert_eq!(sent(&mut server).await.0, 0x82, "the third SUBSCRIBE");
    server
        .write_all(&[0x90, 4, answered[0], answered[1], 0, 0])
        .await
        .expect("the SUBACK");
    let _first = drive!(runner, first, "the first opens").expect("it opens");
    after!(runner, 61);
    let error = drive!(runner, second, "the start fails").expect_err("no SUBACK came");
    assert_eq!(error, NO_SUBACK);
}

/// The server's `Server Keep Alive` of the CONNACK is the interval in force.
#[tokio::test(start_paused = true)]
async fn the_servers_keep_alive_limits_the_wait() {
    connect!(config(), [0x20, 6, 0, 0, 3, 0x13, 0, 10] => runner, server, connected);
    unanswered!(runner, server, connected => opening);
    after!(runner, 9);
    assert!(poll!(&mut opening).is_pending());
    after!(runner, 2);
    let error = drive!(runner, opening, "the start fails").expect_err("no SUBACK came");
    assert_eq!(
        error,
        MqttError::NoAnswer {
            awaited: Awaited::Suback { filter: Some("a") },
            waited: Duration::from_secs(10),
        }
    );
}

#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn without_a_keep_alive_the_wait_has_no_limit() {
    connect!(config().keep_alive(Duration::ZERO), connack(1) => runner, server, connected);
    unanswered!(runner, server, connected => opening);
    after!(runner, 3600);
    assert!(poll!(&mut opening).is_pending());
    let publisher = publisher(&connected, Qos::AtLeastOnce).await;
    let mut held = pin!(publisher.publish(message!(), None));
    assert!(poll!(&mut held).is_pending());
    after!(runner, 3600);
    assert!(poll!(&mut held).is_pending());
}

/// A publish that waits for an identifier was never written, and says so; the session ends with
/// what it waited for. Deliveries do not extend the wait.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_publish_waiting_for_an_identifier_is_not_sent() {
    connect!(config(), connack(1) => runner, server, connected);
    let _subscriber = {
        let mut opening = pin!(
            MqttTopic::new("a")
                .qos(Qos::AtMostOnce)
                .subscribe(&connected)
        );
        assert!(poll!(&mut opening).is_pending());
        assert!(poll!(&mut runner).is_pending());
        grant(&mut server).await;
        drive!(runner, opening, "the subscription opens").expect("it opens")
    };
    let publisher = publisher(&connected, Qos::AtLeastOnce).await;
    drive!(
        runner,
        publisher.publish(message!(), None),
        "the first leaves"
    )
    .expect("it leaves");
    assert_eq!(sent(&mut server).await.0, 0x32, "the first PUBLISH");
    let mut held = pin!(publisher.publish(message!(), None));
    assert!(poll!(&mut held).is_pending());
    // The runner hears of the wait, and counts from here.
    after!(runner, 0);
    after!(runner, 30);
    server
        .write_all(&publish_packet("a", &[1], None, &[0]))
        .await
        .expect("a delivery");
    after!(runner, 29);
    assert!(poll!(&mut held).is_pending());
    after!(runner, 2);
    let error = drive!(runner, held, "the publish answers").expect_err("not sent");
    assert_eq!(error.into_error(), NOT_SENT);
    assert_eq!(
        NOT_SENT.to_string(),
        "mqtt publish not sent: the mqtt server sent no answer"
    );
    let ended = drive!(runner, connected.shutdown(), "the shutdown answers");
    let ended = ended.expect_err("the session was lost");
    assert_eq!(ended, NO_ACKNOWLEDGEMENT);
    assert_eq!(
        ended.to_string(),
        "mqtt: the server sent no acknowledgement of an earlier publish within 60s"
    );
}

/// Each acknowledgement starts the wait of the publishes behind it anew.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn each_acknowledgement_starts_the_wait_anew() {
    connect!(config(), connack(1) => runner, server, connected);
    let publisher = publisher(&connected, Qos::AtLeastOnce).await;
    drive!(
        runner,
        publisher.publish(message!(), None),
        "the first leaves"
    )
    .expect("it leaves");
    let (_, first) = sent(&mut server).await;
    let mut second = pin!(publisher.publish(message!(), None));
    let mut third = pin!(publisher.publish(message!(), None));
    assert!(poll!(&mut second).is_pending());
    assert!(poll!(&mut third).is_pending());
    after!(runner, 0);
    after!(runner, 50);
    server
        .write_all(&[0x40, 2, first[3], first[4]])
        .await
        .expect("the PUBACK");
    drive!(runner, second, "the second leaves").expect("it leaves");
    assert!(poll!(&mut third).is_pending());
    after!(runner, 0);
    after!(runner, 50);
    assert!(poll!(&mut third).is_pending());
    after!(runner, 11);
    let error = drive!(runner, third, "the third answers").expect_err("not sent");
    assert_eq!(error.into_error(), NOT_SENT);
}

/// A `PUBREC` frees no identifier, and starts the wait anew as a `PUBACK` does.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_pubrec_starts_the_wait_anew() {
    connect!(config(), connack(1) => runner, server, connected);
    let publisher = publisher(&connected, Qos::ExactlyOnce).await;
    drive!(
        runner,
        publisher.publish(message!(), None),
        "the first leaves"
    )
    .expect("it leaves");
    let (_, first) = sent(&mut server).await;
    let mut held = pin!(publisher.publish(message!(), None));
    assert!(poll!(&mut held).is_pending());
    after!(runner, 0);
    after!(runner, 50);
    server
        .write_all(&[0x50, 2, first[3], first[4]])
        .await
        .expect("the PUBREC");
    after!(runner, 0);
    after!(runner, 50);
    assert!(poll!(&mut held).is_pending());
    after!(runner, 11);
    let error = drive!(runner, held, "the publish answers").expect_err("not sent");
    assert_eq!(error.into_error(), NOT_SENT);
}

/// Pings go on while a publish waits.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn pings_go_on_while_a_publish_waits() {
    connect!(config(), connack(1) => runner, server, connected);
    let publisher = publisher(&connected, Qos::AtLeastOnce).await;
    drive!(
        runner,
        publisher.publish(message!(), None),
        "the first leaves"
    )
    .expect("it leaves");
    sent(&mut server).await;
    after!(runner, 30);
    let mut held = pin!(publisher.publish(message!(), None));
    assert!(poll!(&mut held).is_pending());
    after!(runner, 31);
    assert_eq!(sent(&mut server).await.0, 0xC0, "the PINGREQ");
    assert!(poll!(&mut held).is_pending());
}

/// A subscription that waits for an identifier fails with what the session waited for.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_subscription_waiting_for_an_identifier_reports_the_missing_answer() {
    connect!(config(), connack(1) => runner, server, connected);
    let publisher = publisher(&connected, Qos::AtLeastOnce).await;
    drive!(
        runner,
        publisher.publish(message!(), None),
        "the first leaves"
    )
    .expect("it leaves");
    let mut opening = pin!(MqttTopic::new("a").subscribe(&connected));
    assert!(poll!(&mut opening).is_pending());
    after!(runner, 0);
    after!(runner, 61);
    let error = drive!(runner, opening, "the start fails").expect_err("no identifier came");
    assert_eq!(error, NO_ACKNOWLEDGEMENT);
    assert!(matches!(poll!(&mut runner), Poll::Pending));
}

/// A `QoS` 1 publish that leaves the broker's only identifier taken, and a second wait for one that
/// is given up.
macro_rules! given_up {
    ($runner:ident, $server:ident, $connected:ident => $publisher:ident) => {{
        let $publisher = publisher(&$connected, Qos::AtLeastOnce).await;
        drive!(
            $runner,
            $publisher.publish(message!(), None),
            "the first leaves"
        )
        .expect("it leaves");
        let (_, first) = sent(&mut $server).await;
        {
            let mut held = pin!($publisher.publish(message!(), None));
            assert!(poll!(&mut held).is_pending());
            // The runner hears of the wait, and counts from here.
            after!($runner, 0);
        }
        ($publisher, first)
    }};
}

/// The limit ends a session somebody waits in: a wait that was given up leaves the session open.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_wait_that_was_given_up_does_not_end_the_session() {
    connect!(config(), connack(1) => runner, server, connected);
    let _publisher = given_up!(runner, server, connected => publisher);
    after!(runner, 61);
    let unacknowledged = self::publisher(&connected, Qos::AtMostOnce).await;
    drive!(
        runner,
        unacknowledged.publish(message!(), None),
        "the session is open"
    )
    .expect("it leaves");
}

/// The limit passed with nobody waiting is not forgotten: the next wait ends the session.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn the_next_wait_after_the_limit_ends_the_session() {
    connect!(config(), connack(1) => runner, server, connected);
    let (publisher, _) = given_up!(runner, server, connected => publisher);
    after!(runner, 61);
    let next = publisher.publish(message!(), None);
    let error = drive!(runner, next, "the publish answers").expect_err("not sent");
    assert_eq!(error.into_error(), NOT_SENT);
    let ended = drive!(runner, connected.shutdown(), "the shutdown answers");
    assert_eq!(ended.expect_err("the session was lost"), NO_ACKNOWLEDGEMENT);
}

/// An acknowledgement that comes after the limit passed, and before the next wait, gives the
/// publishes behind it the whole limit again.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn an_acknowledgement_before_the_next_wait_starts_the_limit_anew() {
    connect!(config(), connack(1) => runner, server, connected);
    let (publisher, first) = given_up!(runner, server, connected => publisher);
    after!(runner, 61);
    server
        .write_all(&[0x40, 2, first[3], first[4]])
        .await
        .expect("the PUBACK");
    after!(runner, 0);
    drive!(
        runner,
        publisher.publish(message!(), None),
        "an identifier is free"
    )
    .expect("it leaves");
    let mut held = pin!(publisher.publish(message!(), None));
    assert!(poll!(&mut held).is_pending());
    after!(runner, 0);
    after!(runner, 59);
    assert!(poll!(&mut held).is_pending());
    after!(runner, 2);
    let error = drive!(runner, held, "the publish answers").expect_err("not sent");
    assert_eq!(error.into_error(), NOT_SENT);
}

/// Publishes that are given up and tried again wait for one limit, whatever else the runner does
/// between them.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn publishes_given_up_and_tried_again_wait_for_one_limit() {
    connect!(config(), connack(1) => runner, server, connected);
    let (publisher, _) = given_up!(runner, server, connected => publisher);
    after!(runner, 30);
    // A command the runner takes while nobody waits.
    let unacknowledged = self::publisher(&connected, Qos::AtMostOnce).await;
    drive!(
        runner,
        unacknowledged.publish(message!(), None),
        "a QoS 0 publish"
    )
    .expect("it leaves");
    let mut held = pin!(publisher.publish(message!(), None));
    assert!(poll!(&mut held).is_pending());
    after!(runner, 0);
    after!(runner, 31);
    let error = drive!(runner, held, "the publish answers").expect_err("not sent");
    assert_eq!(error.into_error(), NOT_SENT);
}

/// A `SUBACK` frees its subscription's identifier, and the publishes behind it wait anew.
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // The publish here is `Publisher::publish`, the trait method itself.
async fn a_freed_identifier_starts_the_limit_anew() {
    connect!(config(), connack(1) => runner, server, connected);
    let publisher = publisher(&connected, Qos::AtLeastOnce).await;
    let mut opening = pin!(MqttTopic::new("a").subscribe(&connected));
    assert!(poll!(&mut opening).is_pending());
    assert!(poll!(&mut runner).is_pending());
    let mut first = pin!(publisher.publish(message!(), None));
    assert!(poll!(&mut first).is_pending());
    after!(runner, 0);
    after!(runner, 50);
    grant(&mut server).await;
    let _subscriber = drive!(runner, opening, "the subscription opens").expect("it opens");
    drive!(runner, first, "the identifier is free").expect("it leaves");
    let mut held = pin!(publisher.publish(message!(), None));
    assert!(poll!(&mut held).is_pending());
    after!(runner, 0);
    after!(runner, 59);
    assert!(poll!(&mut held).is_pending());
    after!(runner, 2);
    let error = drive!(runner, held, "the publish answers").expect_err("not sent");
    assert_eq!(error.into_error(), NOT_SENT);
}
