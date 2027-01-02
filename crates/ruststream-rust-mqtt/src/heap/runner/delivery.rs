//! Placing deliveries: routing a PUBLISH to the queues it was sent for, and dropping a `QoS` 0
//! one whose queue has no room.

use alloc::boxed::Box;
use alloc::string::{String, ToString};

use embedded_io_async::{Read, Write};
use rust_mqtt::client::event::Publish;
use rust_mqtt::client::options::TopicReference;
use rust_mqtt::types::{
    IdentifiedQoS, MqttBinary, MqttString, MqttStringPair, PacketIdentifier, TopicName,
};
use ruststream::HeaderMap;
use ruststream::diagnostics::warn;

use super::{SUBSCRIPTION_IDENTIFIERS, Session, State, USER_PROPERTIES, acknowledge_unrouted};
use crate::drops::Drops;
use crate::heap::error::MqttError;
use crate::heap::link::{Link, Shared};
use crate::heap::message::{Acker, Body, MqttMessage};
use crate::heap::queue::Queue;
use crate::qos::Qos;

/// Counts a delivery dropped because `queue` is full, and says so at the first of the session.
fn dropped(drops: &mut Drops, queue: &Queue) {
    let first = drops.count();
    let due = drops.due();
    if first {
        // This line stands for the sum of one.
        warn!(
            target: "ruststream::rust_mqtt",
            filter = %queue.filter(),
            size = queue.capacity(),
            "an MQTT subscription is full: QoS 0 deliveries are dropped; `.buffer(..)` of the subscription sets how many it holds"
        );
    } else {
        Drops::report(due);
    }
}

/// The settlement of one delivery of `packet`; `None` where the packet carries none.
fn acker(link: &Shared<Link>, packet: Option<PacketIdentifier>) -> Option<Acker> {
    Some(Acker::Wire {
        packet: packet?,
        link: Shared::clone(link),
    })
}

/// Routes a PUBLISH to the subscriptions it was sent for.
pub(super) async fn deliver<Stream: Read + Write>(
    link: &Shared<Link>,
    client: &mut Session<Stream>,
    state: &mut State<'_>,
    publish: Publish<'static, SUBSCRIPTION_IDENTIFIERS, USER_PROPERTIES>,
) -> Result<(), MqttError> {
    let Publish {
        identified_qos,
        topic,
        content_type,
        response_topic,
        correlation_data,
        user_properties,
        subscription_identifiers,
        message,
        ..
    } = publish;
    let (qos, packet) = match identified_qos {
        IdentifiedQoS::AtMostOnce => (Qos::AtMostOnce, None),
        IdentifiedQoS::AtLeastOnce(packet) => (Qos::AtLeastOnce, Some(packet)),
        IdentifiedQoS::ExactlyOnce(packet) => (Qos::ExactlyOnce, Some(packet)),
    };
    // The session announces no incoming topic alias, so every PUBLISH names its topic.
    let topic = match topic {
        TopicReference::Name(topic) | TopicReference::Mapping(topic, _) => topic,
        TopicReference::Alias(_) => {
            return acknowledge_unrouted(client, qos, packet).await;
        }
    };
    let mut identifiers = heapless::Vec::<u32, SUBSCRIPTION_IDENTIFIERS>::new();
    for identifier in &subscription_identifiers {
        let _ = identifiers.push(identifier.value());
    }
    let headers = headers_of(
        &user_properties,
        content_type.as_ref(),
        response_topic.as_ref(),
        correlation_data.as_ref(),
    );

    let mut targets = heapless::Vec::<Shared<Queue>, SUBSCRIPTION_IDENTIFIERS>::new();
    let parts = link.routes.lock(|routes| {
        let mut routes = routes.borrow_mut();
        routes.reach(&identifiers, topic.as_ref().as_str(), |_, queue| {
            let _ = targets.push(Shared::clone(queue));
        });
        if !targets.is_empty() {
            return Some((topic, message, headers));
        }
        // A `QoS` 0 delivery nobody takes is gone, as at-most-once allows; an acknowledged one
        // waits for its subscription. It is held under the lock that found no route, so a route
        // that joins finds it.
        if let Some(packet) = packet {
            routes.hold(MqttMessage::new(
                Body::Wire {
                    topic,
                    payload: message,
                },
                headers,
                qos,
                Some(Acker::Wire {
                    link: Shared::clone(link),
                    packet,
                }),
            ));
        }
        None
    });
    let (Some((topic, message, headers)), Some((owner, others))) = (parts, targets.split_first())
    else {
        return Ok(());
    };
    state.expect_parts(packet, targets.len());
    for queue in others {
        let copy = MqttMessage::new(
            Body::Wire {
                topic: TopicName::new(
                    MqttString::try_from(String::from(topic.as_ref().as_str()))
                        .expect("a topic the client received is a valid string"),
                )
                .expect("a topic the client received is a topic"),
                payload: rust_mqtt::Bytes::Owned(Box::from(&*message)),
            },
            headers.clone(),
            qos,
            acker(link, packet),
        );
        place(state, queue, copy);
    }
    let delivery = MqttMessage::new(
        Body::Wire {
            topic,
            payload: message,
        },
        headers,
        qos,
        acker(link, packet),
    );
    place(state, owner, delivery);
    Ok(())
}

/// Pushes a delivery into its queue, or drops a `QoS` 0 one the queue has no room for.
#[inline]
fn place(state: &mut State<'_>, queue: &Queue, message: MqttMessage) {
    if queue.push(message).is_err() {
        state.full = true;
        dropped(&mut state.drops, queue);
    }
}

/// The headers a delivery carries: its user properties, and the properties that have a header
/// of their own.
fn headers_of(
    user_properties: &[MqttStringPair<'_>],
    content_type: Option<&MqttString<'_>>,
    response_topic: Option<&TopicName<'_>>,
    correlation_data: Option<&MqttBinary<'_>>,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for pair in user_properties {
        headers.insert(
            pair.name.as_str().to_string(),
            ruststream::Bytes::copy_from_slice(pair.value.as_str().as_bytes()),
        );
    }
    if let Some(content_type) = content_type {
        headers.insert(
            "content-type",
            ruststream::Bytes::copy_from_slice(content_type.as_str().as_bytes()),
        );
    }
    if let Some(response_topic) = response_topic {
        headers.insert(
            "reply-to",
            ruststream::Bytes::copy_from_slice(response_topic.as_ref().as_str().as_bytes()),
        );
    }
    if let Some(correlation) = correlation_data {
        headers.insert(
            "correlation-id",
            ruststream::Bytes::copy_from_slice(correlation.as_bytes()),
        );
    }
    headers
}

#[cfg(test)]
mod tests {
    use alloc::vec::Vec;

    use ruststream::IncomingMessage;

    use super::*;

    fn state() -> State<'static> {
        State {
            pending: Vec::new(),
            waiting: None,
            drops: Drops::new(),
            stopping: false,
            full: false,
            split: Vec::new(),
        }
    }

    fn delivery(payload: &'static str, qos: Qos) -> MqttMessage {
        let topic = MqttString::from_str("t").ok().and_then(TopicName::new);
        MqttMessage::new(
            Body::Wire {
                topic: topic.expect("a topic"),
                payload: rust_mqtt::Bytes::Borrowed(payload.as_bytes()),
            },
            HeaderMap::new(),
            qos,
            None,
        )
    }

    fn taken(queue: &Queue) -> Option<String> {
        queue
            .try_next()
            .map(|message| String::from_utf8_lossy(message.payload()).into_owned())
    }

    #[test]
    fn a_full_queue_takes_qos_1_and_drops_the_qos_0_that_arrives() {
        let (mut state, queue) = (state(), Queue::new("a", 1));
        place(&mut state, &queue, delivery("1", Qos::AtMostOnce));
        place(&mut state, &queue, delivery("2", Qos::AtLeastOnce));
        place(&mut state, &queue, delivery("3", Qos::AtMostOnce));
        place(&mut state, &queue, delivery("4", Qos::ExactlyOnce));
        assert_eq!(state.drops.total(), 1);
        for expected in ["1", "2", "4"] {
            assert_eq!(taken(&queue).as_deref(), Some(expected));
        }
        assert_eq!(taken(&queue), None);
    }
}
