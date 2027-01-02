//! How the session shares out the receive buffers, as the server sees it in the CONNECT.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc::channel;
use std::thread;

use ruststream_rust_mqtt::MqttConfig;

use crate::support::{broker_with, connect, leak};

/// The receive maximum a broker with `MESSAGES` buffers announces to a server.
async fn announced<const MESSAGES: usize>() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = leak(listener.local_addr().expect("its address").to_string());
    let (said, heard) = channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("the broker connects");
        let mut connect = [0; 256];
        let len = stream.read(&mut connect).expect("the CONNECT");
        // The properties follow the fixed header (2), the protocol (8) and the keep-alive (2):
        // their length, the session expiry (5), then 0x21, the receive maximum.
        let at = 2 + 10 + 1 + 5;
        assert!(len > at + 2 && connect[at] == 0x21, "a receive maximum");
        let _ = said.send(u16::from_be_bytes([connect[at + 1], connect[at + 2]]));
        stream.write_all(&[0x20, 3, 0, 0, 0]).expect("the CONNACK");
        while stream.read(&mut connect).is_ok_and(|len| len > 0) {}
    });
    let config = MqttConfig::new(address).client_id("buffers");
    let _connected = connect(broker_with::<MESSAGES, 128, 1>(config)).await;
    heard.recv().expect("the CONNECT was read")
}

/// One buffer is the reader's; the rest is halved, the larger half for the server.
#[tokio::test]
async fn the_server_is_asked_for_the_larger_half_of_the_buffers_beside_the_readers() {
    assert_eq!(announced::<3>().await, 1);
    assert_eq!(announced::<4>().await, 2);
    assert_eq!(announced::<5>().await, 2);
    assert_eq!(announced::<8>().await, 4);
}
