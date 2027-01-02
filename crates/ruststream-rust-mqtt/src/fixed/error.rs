//! The error of the device variant.

use core::fmt;
use core::time::Duration;

use ruststream::AckError;
use ruststream::Cause;

/// An error of the MQTT broker.
///
/// Each variant holds only what a device keeps without a heap: the address and the filters are
/// literals of the firmware, and a server's refusal is its reason code.
///
/// # Examples
///
/// ```
/// use ruststream::ConnectedBroker;
/// use ruststream_rust_mqtt::{ConnectedMqttBroker, MqttError};
///
/// /// Ends the session, and tells a lost connection apart from a clean end.
/// async fn power_down(connected: ConnectedMqttBroker) -> bool {
///     match connected.shutdown().await {
///         Ok(_) => true,
///         Err(MqttError::Connection(_) | MqttError::Disconnected { .. }) => false,
///         Err(_) => false,
///     }
/// }
/// # let _ = power_down;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MqttError {
    /// The connection could not be opened.
    #[error("mqtt connection to {address} failed: {reason}")]
    Connect {
        /// The address the broker connects to.
        address: &'static str,
        /// What failed.
        reason: &'static str,
    },
    /// The server refused the connection.
    #[error("the mqtt server at {address} refused the connection with reason code {code:#04x}")]
    Refused {
        /// The address the broker connects to.
        address: &'static str,
        /// The CONNACK reason code.
        code: u8,
    },
    /// The server refused a subscription.
    #[error("mqtt subscribe refused with reason code {code:#04x}")]
    Subscribe {
        /// The SUBACK reason code.
        code: u8,
    },
    /// The connection was lost.
    #[error("mqtt connection lost: {0}")]
    Connection(&'static str),
    /// The server did not answer within the keep-alive interval, and the session ended.
    #[error("mqtt: the server sent no {awaited} within {waited:?}")]
    NoAnswer {
        /// The answer that was awaited.
        awaited: Awaited,
        /// How long it was awaited.
        waited: Duration,
    },
    /// The session ended while a publish waited for a packet identifier: the message was never
    /// written, and publishing it again makes no duplicate. A publish that waited as the broker
    /// shut down answers [`Self::NotConnected`], with the same guarantee.
    #[error("mqtt publish not sent: {0}")]
    NotSent(&'static str),
    /// The server ended the session with a DISCONNECT.
    #[error("the mqtt server ended the session with reason code {code:#04x}")]
    Disconnected {
        /// The DISCONNECT reason code.
        code: u8,
    },
    /// A publish was refused before it was sent.
    #[error("mqtt publish refused: {0}")]
    Publish(&'static str),
    /// A packet does not fit the broker's buffers or the largest packet the server takes.
    #[error("an mqtt packet of {size} bytes does not fit the {capacity} bytes a packet may hold")]
    PacketTooLarge {
        /// The size of the packet.
        size: usize,
        /// The largest packet the broker's buffers and the server take.
        capacity: usize,
    },
    /// The server sent more `QoS` 1 and 2 messages than the receive maximum it was given, so a
    /// delivery found no receive buffer or no place to wait for its subscription. The session
    /// ended, with a DISCONNECT of reason code 0x93.
    #[error(
        "the mqtt server sent more QoS 1 and 2 messages than the receive maximum of {maximum} it was given"
    )]
    ReceiveMaximumExceeded {
        /// The receive maximum the client announced.
        maximum: usize,
    },
    /// The broker is not connected.
    #[error("the mqtt broker is not connected")]
    NotConnected,
    /// A setting the broker cannot use.
    #[error("invalid mqtt setting: {0}")]
    Invalid(&'static str),
    /// Every subscription the broker's memory holds is open.
    #[error("the mqtt broker holds {capacity} subscriptions and all of them are open")]
    NoFreeSubscription {
        /// How many subscriptions the broker's memory holds.
        capacity: usize,
    },
}

/// The answer of the server a session ended waiting for, as [`MqttError::NoAnswer`] names it.
///
/// # Examples
///
/// ```
/// use ruststream_rust_mqtt::{Awaited, MqttError};
///
/// /// The filter whose subscription the server never granted, for the board's fault report.
/// fn unanswered(error: &MqttError) -> Option<&'static str> {
///     match error {
///         MqttError::NoAnswer { awaited: Awaited::Suback { filter }, .. } => *filter,
///         _ => None,
///     }
/// }
/// # let _ = unanswered;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Awaited {
    /// The SUBACK of a subscription.
    Suback {
        /// The filter subscribed to, where it is a literal of the firmware: a filter named at run
        /// time is in the log.
        filter: Option<&'static str>,
    },
    /// An acknowledgement that frees a packet identifier for a publish.
    Acknowledgement,
}

impl fmt::Display for Awaited {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Suback {
                filter: Some(filter),
            } => write!(f, "SUBACK for {filter:?}"),
            Self::Suback { filter: None } => f.write_str("SUBACK"),
            Self::Acknowledgement => f.write_str("acknowledgement of an earlier publish"),
        }
    }
}

impl MqttError {
    /// What the error is, in words that hold no value of it.
    pub(crate) const fn reason(self) -> &'static str {
        self.described().0
    }

    /// The error as the cause a settlement reports, which holds no allocation.
    pub(crate) const fn cause(self) -> Cause {
        let (kind, code) = self.described();
        Cause::new(kind, code)
    }

    const fn described(self) -> (&'static str, i32) {
        match self {
            Self::Connect { .. } => ("the mqtt connection failed", 1),
            Self::Refused { .. } => ("the mqtt server refused the connection", 2),
            Self::Subscribe { .. } => ("the mqtt server refused a subscription", 3),
            Self::Connection(_) => ("the mqtt connection was lost", 4),
            Self::Disconnected { .. } => ("the mqtt server ended the session", 5),
            Self::Publish(_) => ("an mqtt publish was refused", 6),
            Self::PacketTooLarge { .. } => ("an mqtt packet is too large", 7),
            Self::NotConnected => ("the mqtt broker is not connected", 8),
            Self::Invalid(_) => ("an mqtt setting is invalid", 9),
            Self::NoFreeSubscription { .. } => ("every mqtt subscription is open", 10),
            Self::NoAnswer { .. } => ("the mqtt server sent no answer", 11),
            Self::NotSent(_) => ("an mqtt publish was not sent", 12),
            Self::ReceiveMaximumExceeded { .. } => {
                ("the mqtt server exceeded the receive maximum", 13)
            }
        }
    }
}

impl From<MqttError> for AckError {
    fn from(error: MqttError) -> Self {
        Self::Broker(error.cause())
    }
}
