//! The service of `examples/mqtt_subscriptions_buffer.rs` written without `#[subscriber]`: each
//! handler implements `Handle`, and an `Err` outcome settles the delivery as the macro form's
//! return does.
//!
//! ```text
//! cargo test --example manual_mqtt_subscriptions_buffer --features testing
//! ```

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]
// A plain build compiles the services; the tests that use them exist only in the test build.
#![cfg_attr(not(test), allow(dead_code))]

use std::future::{Future, ready};

use ruststream::{Outgoing, nonzero};
use ruststream_rust_mqtt::prelude::*;
use serde::{Deserialize, Serialize};

/// A setting as the server keeps it for the device.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Setting {
    value: i16,
}

// --8<-- [start:descriptor]
/// The server keeps twenty settings of the device retained, and sends all of them at once as the
/// subscription opens.
struct Configure;

impl Handle<Setting> for Configure {
    fn handle(
        &self,
        _setting: &Setting,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        ready(Ok(()))
    }
}

fn app(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
    EmbeddedApp::new().with_broker(broker, |b| {
        b.include(
            subscriber("valve-7/config/+", Configure)
                .map_source(|_| {
                    MqttFilter::new("valve-7/config/+")
                        .qos(Qos::AtMostOnce)
                        .buffer(nonzero!(20))
                })
                .build(),
        )
    })
}
// --8<-- [end:descriptor]

fn main() {}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use embassy_futures::block_on;
    use ruststream::testing::embedded::TestApp;

    use super::*;

    #[test]
    fn every_setting_reaches_the_handler() -> Result<(), Box<dyn Error>> {
        block_on(async {
            let (broker, _runner) = MqttBroker::new(MqttConfig::new("192.168.1.10:1883"));
            let tb = TestApp::start(app(broker)).await?;
            let server = tb.broker::<MqttBroker>();
            for index in 0..20 {
                server
                    .message(&Setting { value: index })
                    .to(format!("valve-7/config/{index}"))
                    .publish()
                    .await?;
            }

            server.subscriber("valve-7/config/+").assert_called(20);
            tb.shutdown().await?;
            Ok(())
        })
    }
}
