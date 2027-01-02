//! [`MqttMessage`], one delivery of the device variant, and its settlement.

use core::fmt;

use ruststream::{AckError, Headers, IncomingMessage, Partitioned, Settle};

use crate::PARTITION_KEY_HEADER;
use crate::fixed::error::MqttError;
use crate::fixed::state::{Command, Delivery, Link, Mode};
use crate::qos::Qos;

/// One delivery of an MQTT subscription.
///
/// It holds the receive buffer the PUBLISH arrived in, and its topic and payload borrow from it:
/// nothing of the packet is copied but its headers. The buffer goes back to the broker when the
/// handler settles the delivery or drops it.
///
/// The handler's settlement is the acknowledgement: `ack` sends the PUBACK of a `QoS` 1 delivery
/// and the PUBREC of a `QoS` 2 one (the broker completes the handshake when the server releases
/// it). A `QoS` 0 delivery carries no acknowledgement and answers [`AckError::Unsupported`]. MQTT has no negative acknowledgement, so `nack(true)`
/// answers [`AckError::Unsupported`] too and leaves the message unacknowledged, for the server to
/// redeliver when a persistent session resumes; `nack(false)` acknowledges it, which is how a
/// delivery is dropped.
///
/// A PUBLISH the server sends once for several subscriptions reaches each of them as a delivery
/// that reads the one buffer. The server gets its acknowledgement once every one of them is
/// acknowledged or dropped with `nack(false)`. If one is not (`nack(true)`, a retry, a delivery
/// or a subscription dropped unsettled), none is sent, and a resumed session brings the message
/// to all of them again, those that had settled it included.
///
/// A handler holds a `QoS` 0 delivery against the share
/// [`MqttState`](crate::MqttState) gives them: with four receive buffers one is handled at a time,
/// and the next waits until that one is settled or dropped.
///
/// Headers are the MQTT 5 user properties; the content type, response topic and correlation
/// data arrive as the `content-type`, `reply-to` and `correlation-id` headers.
///
/// # Examples
///
/// ```
/// # mod demo {
/// use ruststream::runtime::{EmbeddedApp, HandlerOutcome, Mounts};
/// use ruststream::{Deserialized, subscriber};
/// use ruststream_rust_mqtt::{MqttBroker, MqttTopic};
///
/// /// The raw bytes of a reading, borrowed from the broker's receive buffer.
/// #[derive(Deserialized)]
/// struct Reading<'a>(&'a [u8]);
///
/// /// Acknowledges a reading once it is stored: the PUBACK leaves with the outcome.
/// #[subscriber(MqttTopic::new("sensors/temp"))]
/// async fn store(reading: &Reading<'_>) -> HandlerOutcome {
///     let _ = reading.0;
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app(runtime = embassy)]
/// pub fn app(broker: MqttBroker) -> EmbeddedApp<impl Mounts> {
///     EmbeddedApp::new().with_broker(broker, |b| b.include(store))
/// }
/// # }
/// # fn main() {}
/// ```
pub struct MqttMessage<
    const MESSAGES: usize = 4,
    const PACKET: usize = 1024,
    const SUBSCRIPTIONS: usize = 8,
> {
    #[cfg(feature = "testing")]
    _counted: Option<crate::fixed::testing::Counted<MESSAGES, PACKET, SUBSCRIPTIONS>>,
    inbound: Delivery<PACKET>,
    // Declared after `inbound`: fields drop in this order, and the buffer has to be free before
    // the place is. An executor of higher priority that runs between the two would otherwise hand
    // out the next `QoS` 0 delivery while this one still holds its buffer.
    place: Place<MESSAGES, PACKET, SUBSCRIPTIONS>,
}

/// The broker of a delivery, and the place in the handlers' `QoS` 0 share that the delivery
/// holds until it drops.
struct Place<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> {
    link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    // The buffer no longer tells by the time this drops.
    qos0: bool,
}

impl<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> Drop
    for Place<MESSAGES, PACKET, SUBSCRIPTIONS>
{
    fn drop(&mut self) {
        if self.qos0 {
            self.link
                .table
                .lock(|table| table.borrow_mut().release_qos0());
        }
    }
}

impl<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> fmt::Debug
    for MqttMessage<MESSAGES, PACKET, SUBSCRIPTIONS>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttMessage")
            .field("topic", &self.topic())
            .field("qos", &self.inbound.qos)
            .field("payload_len", &self.payload().len())
            .finish_non_exhaustive()
    }
}

impl<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize>
    MqttMessage<MESSAGES, PACKET, SUBSCRIPTIONS>
{
    pub(crate) fn new(
        inbound: Delivery<PACKET>,
        link: &'static Link<MESSAGES, PACKET, SUBSCRIPTIONS>,
    ) -> Self {
        Self {
            #[cfg(feature = "testing")]
            _counted: inbound
                .counted
                .then(|| crate::fixed::testing::Counted::new(link)),
            place: Place {
                link,
                qos0: inbound.qos == Qos::AtMostOnce,
            },
            inbound,
        }
    }

    /// The topic this delivery was published to, which a wildcard filter does not name.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.inbound.topic()
    }

    /// The quality of service the server delivered this message at: the lesser of the
    /// subscription's and the publisher's.
    #[must_use]
    pub fn qos(&self) -> Qos {
        self.inbound.qos
    }

    /// Hands the settlement to the transport.
    async fn settle(self) -> Result<(), AckError> {
        let (packet, qos, session) = (self.inbound.packet, self.inbound.qos, self.inbound.session);
        let link = self.place.link;
        // The buffer goes back before the acknowledgement waits for room in the runner's queue,
        // so a full queue never holds a buffer the runner needs to read with.
        drop(self);
        if packet == 0 {
            return Err(AckError::Unsupported);
        }
        match link.mode() {
            None => Err(MqttError::NotConnected.into()),
            Some(Mode::Wire) => {
                if link.session() != session {
                    // The session the delivery arrived in is gone, and the packet with it.
                    return Err(MqttError::NotConnected.into());
                }
                link.commands
                    .send(Command::Ack {
                        packet,
                        qos,
                        session,
                    })
                    .await;
                Ok(())
            }
            #[cfg(feature = "testing")]
            Some(Mode::InProcess) => Ok(()),
        }
    }
}

impl<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> IncomingMessage
    for MqttMessage<MESSAGES, PACKET, SUBSCRIPTIONS>
{
    fn payload(&self) -> &[u8] {
        self.inbound.payload()
    }

    fn headers(&self) -> &Headers {
        &self.inbound.headers
    }

    fn partition_key(&self) -> Option<&[u8]> {
        self.inbound.headers.get(PARTITION_KEY_HEADER)
    }
}

impl<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> Settle
    for MqttMessage<MESSAGES, PACKET, SUBSCRIPTIONS>
{
    async fn ack(self) -> Result<(), AckError> {
        self.settle().await
    }

    async fn nack(self, requeue: bool) -> Result<(), AckError> {
        if requeue {
            // MQTT has no negative acknowledgement: an unacknowledged message comes back only
            // when a persistent session resumes. Acknowledging it here would lose it.
            Err(AckError::Unsupported)
        } else {
            self.settle().await
        }
    }
}

impl<const MESSAGES: usize, const PACKET: usize, const SUBSCRIPTIONS: usize> Partitioned
    for MqttMessage<MESSAGES, PACKET, SUBSCRIPTIONS>
{
    fn partition_key(&self) -> Option<&[u8]> {
        IncomingMessage::partition_key(self)
    }
}

#[cfg(test)]
mod tests {
    extern crate std;

    use core::sync::atomic::{AtomicUsize, Ordering};
    use core::task::{Context, Poll, Waker};
    use std::sync::Arc;
    use std::task::Wake;

    use spin::RwLock;
    use static_cell::ConstStaticCell;

    use super::*;
    use crate::fixed::state::{Inbound, MqttState, Name};

    /// Looks at the buffer of the delivery from inside the wake that gives its place back, as an
    /// executor of higher priority would.
    struct Looks {
        buffer: &'static RwLock<Inbound<128>>,
        readers: AtomicUsize,
    }

    impl Wake for Looks {
        fn wake(self: Arc<Self>) {
            self.readers
                .store(self.buffer.reader_count(), Ordering::Relaxed);
        }
    }

    #[test]
    fn the_buffer_of_a_qos0_delivery_is_free_before_its_place_is() {
        static STATE: ConstStaticCell<MqttState<3, 128, 1>> =
            ConstStaticCell::new(MqttState::new());
        let link = STATE.take().split();
        let held = link
            .table
            .lock(|table| {
                table
                    .borrow_mut()
                    .join(Name::Static("a"), None, Qos::AtMostOnce)
            })
            .expect("the table has room")
            .held;
        let inbound = link
            .free_buffer()
            .expect("every buffer is free")
            .downgrade();
        let buffer = link.lock_of(&inbound);
        link.table
            .lock(|table| table.borrow_mut().push(held.index, inbound));
        let inbound = link
            .table
            .lock(|table| table.borrow_mut().try_next(held))
            .expect("the delivery waits");
        let message = MqttMessage::new(inbound, link);

        let looks = Arc::new(Looks {
            buffer,
            readers: AtomicUsize::new(usize::MAX),
        });
        let waker = Waker::from(Arc::clone(&looks));
        let next = link.table.lock(|table| {
            table
                .borrow_mut()
                .poll_next(held, &Context::from_waker(&waker))
        });
        assert!(matches!(next, Poll::Pending));

        drop(message);
        assert_eq!(looks.readers.load(Ordering::Relaxed), 0);
    }
}
