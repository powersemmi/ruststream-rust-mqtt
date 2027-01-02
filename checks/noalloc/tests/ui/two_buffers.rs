//! A memory of two buffers has none left for a handler.

use ruststream_rust_mqtt::MqttState;

static MQTT: MqttState<2, 128, 1> = MqttState::new();

fn main() {
    let _ = &MQTT;
}
