//! The count of the `QoS` 0 deliveries a runner drops while it waits for an answer of the server.

use ruststream::diagnostics::warn;

/// The `QoS` 0 deliveries dropped since the session began. The first is reported at once by the
/// runner, which knows what dropped it; the sum when a wait ends, after the first time only once
/// it has doubled, and when the session ends.
pub(crate) struct Drops {
    total: usize,
    reported: usize,
}

impl Drops {
    /// Nothing dropped yet.
    pub(crate) const fn new() -> Self {
        Self {
            total: 0,
            reported: 0,
        }
    }

    /// Counts one, and says whether it is the first of the session.
    pub(crate) const fn count(&mut self) -> bool {
        let first = self.total == 0;
        self.total = self.total.saturating_add(1);
        first
    }

    /// How many have been dropped, which the heap runner's tests read.
    #[cfg(all(test, feature = "alloc"))]
    pub(crate) const fn total(&self) -> usize {
        self.total
    }

    /// Whether the sum is worth a line at the end of a wait.
    pub(crate) const fn is_due(&self) -> bool {
        self.total > 0 && self.total >= self.reported.saturating_mul(2)
    }

    /// The sum to report at the end of a wait, if it is due.
    pub(crate) fn due(&mut self) -> Option<usize> {
        self.is_due().then(|| {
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

    pub(crate) fn report(sum: Option<usize>) {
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

#[cfg(test)]
mod tests {
    use std::vec::Vec;

    use super::*;

    extern crate std;

    #[test]
    fn the_sum_is_reported_again_only_once_it_has_doubled_and_at_the_end() {
        let mut drops = Drops::new();
        assert_eq!(drops.due(), None);
        let mut reports = Vec::new();
        for dropped in 0..10 {
            assert_eq!(drops.count(), dropped == 0);
            reports.extend(drops.due());
        }
        assert_eq!(reports, [1, 2, 4, 8]);
        assert_eq!(drops.rest(), Some(10));
        assert_eq!(drops.rest(), None);
    }
}
