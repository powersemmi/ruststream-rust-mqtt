//! Placing deliveries: routing a PUBLISH to the queues it was sent for, and what happens to one
//! whose queue has no room.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::mem;
use core::task::{Context, Poll};

use embedded_io_async::{Read, Write};
use rust_mqtt::client::event::Publish;
use rust_mqtt::client::options::TopicReference;
use rust_mqtt::types::{IdentifiedQoS, MqttBinary, MqttString, MqttStringPair, TopicName};
use ruststream::HeaderMap;
use ruststream::diagnostics::warn;

use super::{SUBSCRIPTION_IDENTIFIERS, Session, State, USER_PROPERTIES, acknowledge_unrouted};
use crate::heap::error::MqttError;
use crate::heap::link::{Link, Shared, SubscribeRequest};
use crate::heap::message::{Acker, Body, MqttMessage};
use crate::heap::queue::Queue;
use crate::qos::Qos;

/// A delivery whose queue had no room for it.
pub(super) struct Parked {
    message: MqttMessage,
    queue: Shared<Queue>,
    fan: Option<Fan>,
}

/// The part a set-aside delivery has in one that went to several subscriptions and is to be
/// acknowledged: a copy, or the one that owns the acknowledgement. Both carry its number.
#[derive(Clone, Copy)]
enum Fan {
    Copy(u32),
    Owner(u32),
}

/// The `QoS` 0 deliveries dropped since the session began. The first is reported at once; the
/// sum when a wait ends, after the first time only once it has doubled, and when the session ends.
#[derive(Default)]
pub(super) struct Drops {
    total: usize,
    reported: usize,
}

impl Drops {
    fn count(&mut self, queue: &Queue) {
        if self.total == 0 {
            warn!(
                target: "ruststream::rust_mqtt",
                filter = %queue.filter(),
                size = queue.capacity(),
                "an MQTT subscription is full while the server's answer is awaited: QoS 0 deliveries are dropped; `.buffer(..)` of the subscription sets how many it holds"
            );
        }
        self.total = self.total.saturating_add(1);
    }

    /// The sum to report at the end of a wait, if it is due.
    pub(super) fn due(&mut self) -> Option<usize> {
        let due = self.total > 0 && self.total >= self.reported.saturating_mul(2);
        due.then(|| {
            self.reported = self.total;
            self.total
        })
    }

    /// The sum to report at the end of the session, if the last report fell short of it.
    fn rest(&mut self) -> Option<usize> {
        let rest = self.total > self.reported;
        rest.then(|| {
            self.reported = self.total;
            self.total
        })
    }

    pub(super) fn report(sum: Option<usize>) {
        if let Some(dropped) = sum {
            warn!(
                target: "ruststream::rust_mqtt",
                dropped,
                "the MQTT runner has dropped QoS 0 deliveries while it waited for the server, since the session began"
            );
        }
    }
}

impl Drop for Drops {
    fn drop(&mut self) {
        let rest = self.rest();
        Self::report(rest);
    }
}

/// Ready once the queue of a delivery that may move has room.
pub(super) fn poll_room(parked: &[Parked], cx: &Context<'_>) -> Poll<()> {
    for (at, entry) in parked.iter().enumerate() {
        if may_move(parked, at) && entry.queue.poll_room(cx).is_ready() {
            return Poll::Ready(());
        }
    }
    Poll::Pending
}

/// Whether the delivery set aside at `at` may move: none older of its subscription is still
/// aside, and none of the copies made of it. A delivery reaching its handler before its copies
/// have their places would free the server to send another, and the copies would have no bound.
fn may_move(parked: &[Parked], at: usize) -> bool {
    let (ahead, rest) = parked.split_at(at);
    let entry = &rest[0];
    !ahead.iter().any(|older| {
        Shared::ptr_eq(&older.queue, &entry.queue)
            || matches!(
                (older.fan, entry.fan),
                (Some(Fan::Copy(copied)), Some(Fan::Owner(owned))) if copied == owned
            )
    })
}

/// Moves every set-aside delivery that may move into its queue while the queue has room.
pub(super) fn unpark(parked: &mut Vec<Parked>) {
    let mut at = 0;
    while at < parked.len() {
        if !may_move(parked, at) {
            at += 1;
            continue;
        }
        let Parked {
            message,
            queue,
            fan,
        } = parked.remove(at);
        // A refused delivery stays, and keeps the ones behind it in their places.
        if let Err(message) = queue.push(message) {
            parked.insert(
                at,
                Parked {
                    message,
                    queue,
                    fan,
                },
            );
            at += 1;
        }
    }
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
    link.routes.lock(|routes| {
        routes
            .borrow_mut()
            .reach(&identifiers, topic.as_ref().as_str(), |_, queue| {
                let _ = targets.push(Shared::clone(queue));
            });
    });
    let Some((owner, others)) = targets.split_first() else {
        // A `QoS` 0 delivery nobody takes is gone, as at-most-once allows; an acknowledged one
        // waits for its subscription.
        if let Some(packet) = packet {
            state.held.push(MqttMessage::new(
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
        return Ok(());
    };
    // A packet that names several subscriptions was sent once for all of them: every other one
    // receives a copy that settles nothing, and the first owns the acknowledgement.
    let parked = state.parked.len();
    let fan = packet.filter(|_| !others.is_empty()).map(|_| {
        state.fans = state.fans.wrapping_add(1);
        state.fans
    });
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
            None,
        );
        place(state, queue, copy, fan.map(Fan::Copy));
    }
    let delivery = MqttMessage::new(
        Body::Wire {
            topic,
            payload: message,
        },
        headers,
        qos,
        packet.map(|packet| Acker::Wire {
            link: Shared::clone(link),
            packet,
        }),
    );
    place_owner(state, owner, delivery, fan, parked);
    Ok(())
}

/// Places the delivery that owns the acknowledgement, after its copies: `before` is how many
/// deliveries were set aside when the first copy was placed, `fan` the number the copies carry.
#[inline]
fn place_owner(
    state: &mut State<'_>,
    queue: &Shared<Queue>,
    delivery: MqttMessage,
    fan: Option<u32>,
    before: usize,
) {
    // The copies are in their places before the delivery that holds the server back is in its own.
    match fan {
        Some(fan) if state.parked.len() > before => {
            state.held_back = true;
            state.parked.push(Parked {
                message: delivery,
                queue: Shared::clone(queue),
                fan: Some(Fan::Owner(fan)),
            });
        }
        _ => place(state, queue, delivery, None),
    }
}

/// Hands the held deliveries a new subscription's filter matches to that subscription.
pub(super) fn release_held(link: &Shared<Link>, state: &mut State<'_>, request: &SubscribeRequest) {
    if state.held.is_empty() {
        return;
    }
    let filter = crate::heap::routes::plain_filter(&request.wire_filter);
    let held = mem::take(&mut state.held);
    for message in held {
        if !crate::topic::matches(message.topic(), filter) {
            state.held.push(message);
            continue;
        }
        let mut target = None;
        link.routes.lock(|routes| {
            routes
                .borrow_mut()
                .reach(&[request.identifier], message.topic(), |_, queue| {
                    target = Some(Shared::clone(queue));
                });
        });
        match target {
            Some(queue) => place(state, &queue, message, None),
            None => state.held.push(message),
        }
    }
}

/// Pushes a delivery into its queue. One that does not fit, or would pass an older one set
/// aside, is set aside too; a `QoS` 0 one is dropped instead while an answer is awaited.
#[inline]
fn place(state: &mut State<'_>, queue: &Shared<Queue>, message: MqttMessage, fan: Option<Fan>) {
    let behind = state
        .parked
        .iter()
        .any(|older| Shared::ptr_eq(&older.queue, queue));
    // No `Option` in between: the delivery is moved as few times as the queue allows.
    let message = if behind {
        message
    } else {
        match queue.push(message) {
            Ok(()) => return,
            Err(refused) => refused,
        }
    };
    state.held_back = true;
    if message.qos() == Qos::AtMostOnce && state.awaited() {
        state.drops.count(queue);
    } else {
        state.parked.push(Parked {
            message,
            queue: Shared::clone(queue),
            fan,
        });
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
    use ruststream::IncomingMessage;

    use super::super::publish::HeldPublish;
    use super::*;
    use crate::heap::config::MqttConfig;

    fn state() -> State<'static> {
        State {
            pending: Vec::new(),
            parked: Vec::new(),
            waiting: None,
            drops: Drops::default(),
            stopping: false,
            held_back: false,
            fans: 0,
            held: Vec::new(),
        }
    }

    /// A queue with room for one delivery.
    fn queue(filter: &str) -> Shared<Queue> {
        Shared::new(Queue::new(filter, 1))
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
    fn a_new_delivery_does_not_pass_one_set_aside() {
        let (mut state, queue) = (state(), queue("a"));
        place(&mut state, &queue, delivery("1", Qos::AtLeastOnce), None);
        place(&mut state, &queue, delivery("2", Qos::AtLeastOnce), None);
        assert_eq!(taken(&queue).as_deref(), Some("1"));
        // The queue has room, and the second delivery has not moved into it yet.
        place(&mut state, &queue, delivery("3", Qos::AtLeastOnce), None);
        unpark(&mut state.parked);
        assert_eq!(taken(&queue).as_deref(), Some("2"));
        unpark(&mut state.parked);
        assert_eq!(taken(&queue).as_deref(), Some("3"));
    }

    #[test]
    fn a_full_queue_does_not_hold_back_another() {
        let mut state = state();
        let (full, freed) = (queue("full"), queue("freed"));
        for queue in [&full, &freed] {
            place(&mut state, queue, delivery("1", Qos::AtLeastOnce), None);
            place(&mut state, queue, delivery("2", Qos::AtLeastOnce), None);
        }
        assert_eq!(taken(&freed).as_deref(), Some("1"));
        unpark(&mut state.parked);
        assert_eq!(taken(&freed).as_deref(), Some("2"));
        assert_eq!(state.parked.len(), 1);
    }

    #[test]
    fn the_owner_of_an_acknowledgement_moves_after_its_copies() {
        let mut state = state();
        let (owner, copied) = (queue("owner"), queue("copied"));
        place(
            &mut state,
            &copied,
            delivery("older", Qos::AtLeastOnce),
            None,
        );
        place(
            &mut state,
            &copied,
            delivery("copy", Qos::AtLeastOnce),
            Some(Fan::Copy(1)),
        );
        place_owner(
            &mut state,
            &owner,
            delivery("owner", Qos::AtLeastOnce),
            Some(1),
            0,
        );
        unpark(&mut state.parked);
        assert_eq!(taken(&owner), None);
        assert_eq!(taken(&copied).as_deref(), Some("older"));
        unpark(&mut state.parked);
        assert_eq!(taken(&copied).as_deref(), Some("copy"));
        assert_eq!(taken(&owner).as_deref(), Some("owner"));
    }

    #[test]
    fn a_qos_0_delivery_is_dropped_only_while_an_answer_is_awaited() {
        let (mut state, queue) = (state(), queue("a"));
        place(&mut state, &queue, delivery("1", Qos::AtMostOnce), None);
        place(&mut state, &queue, delivery("2", Qos::AtMostOnce), None);
        assert_eq!((state.parked.len(), state.drops.total), (1, 0));
        let link = Link::new(MqttConfig::new("mqtt://127.0.0.1:1"));
        state.waiting = Some(HeldPublish::take(&link, 0));
        place(&mut state, &queue, delivery("3", Qos::AtMostOnce), None);
        assert_eq!((state.parked.len(), state.drops.total), (1, 1));
    }

    #[test]
    fn the_sum_of_dropped_deliveries_is_reported_again_once_it_has_doubled() {
        let queue = queue("a");
        let mut drops = Drops::default();
        assert_eq!(drops.due(), None);
        let mut reports = Vec::new();
        for _ in 0..10 {
            drops.count(&queue);
            reports.extend(drops.due());
        }
        assert_eq!(reports, [1, 2, 4, 8]);
        assert_eq!(drops.rest(), Some(10));
        assert_eq!(drops.rest(), None);
    }
}
