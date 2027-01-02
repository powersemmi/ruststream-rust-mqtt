//! The limit on an awaited answer. A server whose queue to the client is full drops a SUBACK or
//! a PUBACK with the messages, and MQTT lets neither packet be sent again on the connection, so a
//! wait that passes the keep-alive interval ends the session.
//!
//! One timer serves the oldest unanswered SUBSCRIBE and one the publishes that wait for a packet
//! identifier. The runner sends the SUBSCRIBEs of a starting app one after another, so each counts
//! from its own sending; one sent while another is unanswered counts from the answer to that one.

use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::Poll;

use ruststream::diagnostics::warn;

use crate::qos::Qos;

/// What one timer is armed for. Arming for the same thing again leaves the timer running, and
/// arming for another starts it anew.
pub(super) struct Armed<Key> {
    key: Option<Key>,
}

impl<Key: Copy + PartialEq> Armed<Key> {
    pub(super) const fn new() -> Self {
        Self { key: None }
    }

    /// Runs `timer` for `due`, or stops it where nothing is due.
    pub(super) fn arm<Timer>(
        &mut self,
        due: Option<Key>,
        mut timer: Pin<&mut Option<Timer>>,
        start: impl FnOnce() -> Timer,
    ) {
        if self.key != due {
            self.key = due;
            timer.set(due.map(|_| start()));
        }
    }
}

/// Completes once the armed `timer` does, and never while none is armed. A future of one branch
/// and no state of its own: the serving loop polls two of them before every packet.
pub(super) fn elapsed<Timer: Future<Output = ()>>(
    mut timer: Pin<&mut Option<Timer>>,
) -> impl Future<Output = ()> {
    poll_fn(move |cx| match timer.as_mut().as_pin_mut() {
        Some(timer) => timer.poll(cx),
        None => Poll::Pending,
    })
}

/// The publishes written and not acknowledged, and how many acknowledgements have come. Their
/// publishers were answered when they were written, so only the log tells of the ones left.
pub(super) struct Published {
    qos1: u16,
    qos2: u16,
    acknowledgements: u32,
}

impl Published {
    pub(super) const fn new() -> Self {
        Self {
            qos1: 0,
            qos2: 0,
            acknowledgements: 0,
        }
    }

    /// Counts a publish whose write has begun.
    pub(super) const fn written(&mut self, qos: Qos) {
        match qos {
            Qos::AtMostOnce => {}
            Qos::AtLeastOnce => self.qos1 = self.qos1.saturating_add(1),
            Qos::ExactlyOnce => self.qos2 = self.qos2.saturating_add(1),
        }
    }

    /// A PUBACK, PUBREC or PUBCOMP came, which starts the wait of the publishes behind anew.
    pub(super) const fn answered(&mut self) {
        self.acknowledgements = self.acknowledgements.wrapping_add(1);
    }

    /// The exchange of a publish at `qos` is over.
    pub(super) const fn finished(&mut self, qos: Qos) {
        match qos {
            Qos::AtMostOnce => {}
            Qos::AtLeastOnce => self.qos1 = self.qos1.saturating_sub(1),
            Qos::ExactlyOnce => self.qos2 = self.qos2.saturating_sub(1),
        }
    }

    pub(super) const fn acknowledgements(&self) -> u32 {
        self.acknowledgements
    }

    /// Says what the session leaves unacknowledged as it ends.
    pub(super) fn report(&self) {
        let (qos1, qos2) = (self.qos1, self.qos2);
        if qos1 > 0 || qos2 > 0 {
            warn!(
                target: "ruststream::rust_mqtt",
                unacknowledged = u32::from(qos1) + u32::from(qos2),
                qos1,
                qos2,
                "the MQTT session ended with publishes the server has not acknowledged: it may have them"
            );
        }
    }
}
