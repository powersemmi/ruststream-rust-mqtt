//! The keep-alive in force is the one the server names in its CONNACK.

use core::time::Duration;

use ruststream::ConnectedBroker;
use ruststream_rust_mqtt::MqttConfig;

use crate::support::{WAIT, connect, keep_alive_server, live_broker_with, unique_client_id};

/// The first packet of an idle session of a client that asked for `asked`, on a server that
/// names `named` seconds.
async fn first_packet(asked: Duration, named: u16) -> Option<u8> {
    // Longer than the shorter of the two intervals, so a ping at it arrives in time.
    let (url, heard) = keep_alive_server(named, Duration::from_millis(2500));
    let config = MqttConfig::new(url)
        .client_id(unique_client_id("keep-alive"))
        .keep_alive(asked);
    let connected = connect(live_broker_with(config)).await;
    let packet = tokio::task::spawn_blocking(move || heard.recv_timeout(WAIT))
        .await
        .expect("the wait ends")
        .expect("the server answers");
    connected.shutdown().await.expect("the broker ends");
    packet
}

const PINGREQ: u8 = 0xC0;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_asks_for_less_is_pinged_at_its_interval() {
    assert_eq!(
        first_packet(Duration::from_secs(30), 1).await,
        Some(PINGREQ)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_switches_the_keep_alive_off_is_not_pinged() {
    assert_eq!(first_packet(Duration::from_secs(1), 0).await, None);
}
