//! Session-local transmissions. Admission and retained retry payloads live elsewhere.

use ozzy_proto::RequestId;
use std::collections::VecDeque;

/// One request with the sequences `start..end`.
pub(super) struct Sent {
    /// When the transport took it, for profiling only.
    pub(super) admitted_at: Option<std::time::Instant>,
    pub(super) id: RequestId,
    pub(super) start: u64,
    pub(super) end: u64,
    /// Payload bytes of its records, before compression of the request.
    pub(super) bytes: usize,
}

/// The requests that wait for confirmation, oldest first and without gaps
/// between them. Each session has a new one, and so has each replay within it.
pub(super) struct Window {
    /// The confirmed prefix this window began with.
    first: u64,
    /// The first sequence not sent in this window.
    next: u64,
    /// The sum of `Sent::bytes` still unconfirmed.
    bytes: usize,
    sent: VecDeque<Sent>,
}

impl Window {
    /// Reconnect starts at the shared confirmed prefix, with no old correlations.
    pub(super) fn new(first: u64, capacity: usize) -> Self {
        Self {
            first,
            next: first,
            bytes: 0,
            sent: VecDeque::with_capacity(capacity),
        }
    }

    pub(super) fn next(&self) -> u64 {
        self.next
    }

    pub(super) fn requests(&self) -> usize {
        self.sent.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.sent.is_empty()
    }

    /// Called only after transport accepts the complete message. Preparation
    /// and `WouldBlock` must not make records eligible for confirmation.
    pub(super) fn sent(&mut self, request: Sent) {
        debug_assert!(request.start == self.next && request.end > request.start);
        self.next = request.end;
        self.bytes += request.bytes;
        self.sent.push_back(request);
    }

    pub(super) fn correlates(&self, id: RequestId) -> bool {
        self.sent.iter().any(|sent| sent.id == id)
    }

    /// An earlier request may still confirm while this one is refused.
    pub(super) fn has_prior(&self, id: RequestId) -> bool {
        self.sent
            .iter()
            .position(|sent| sent.id == id)
            .is_some_and(|position| position > 0)
    }

    pub(super) fn precedes(&self, left: RequestId, right: RequestId) -> bool {
        let position = |id| self.sent.iter().position(|sent| sent.id == id);
        matches!((position(left), position(right)), (Some(left), Some(right)) if left < right)
    }

    /// Sent requests are contiguous from the oldest unconfirmed one through
    /// `next`. A range is covered when it lies within them and `id` names a
    /// live request holding part of it, so one reply may span requests.
    fn covers(&self, id: RequestId, first: u64, end: u64) -> bool {
        self.sent
            .front()
            .is_some_and(|oldest| first >= oldest.start)
            && end <= self.next
            && self
                .sent
                .iter()
                .any(|sent| sent.id == id && first < sent.end && end > sent.start)
    }

    /// Whether a confirmed range was sent in this window and leaves no gap
    /// after the confirmed prefix. It may repeat a part of that.
    pub(super) fn accepts(&self, id: RequestId, first: u64, end: u64, confirmed: u64) -> bool {
        first >= self.first && first <= confirmed && self.covers(id, first, end)
    }

    /// A sent range that starts after the confirmed prefix. The records
    /// between them stay unconfirmed until their own confirmation arrives.
    pub(super) fn skips(&self, id: RequestId, first: u64, end: u64, confirmed: u64) -> bool {
        first > confirmed && first < end && self.covers(id, first, end)
    }

    /// Payload retirement supplies the exact newly confirmed byte count.
    /// Partial replies return bytes but retain their request's slot and ID.
    pub(super) fn confirm(&mut self, end: u64, bytes: usize) {
        debug_assert!(end <= self.next && bytes <= self.bytes);
        while let Some(sent) = self.sent.pop_front_if(|sent| sent.end <= end) {
            crate::profiling::finish(crate::profiling::Stage::RequestRoundtrip, sent.admitted_at);
        }
        self.bytes -= bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sent(id: u8, start: u64, end: u64, bytes: usize) -> Sent {
        Sent {
            admitted_at: None,
            id: RequestId::from_bytes([id; 16]),
            start,
            end,
            bytes,
        }
    }

    #[test]
    fn partial_confirmation_keeps_request_slot_and_correlation() {
        let mut window = Window::new(10, 2);
        window.sent(sent(1, 10, 14, 64));
        window.sent(sent(2, 14, 17, 48));
        window.confirm(12, 32);
        assert_eq!((window.requests(), window.bytes), (2, 80));
        assert!(window.correlates(RequestId::from_bytes([1; 16])));
        window.confirm(14, 32);
        assert_eq!((window.requests(), window.bytes), (1, 48));
        assert!(!window.correlates(RequestId::from_bytes([1; 16])));
        window.confirm(17, 48);
        assert!(window.is_empty());
        assert_eq!((window.next(), window.bytes), (17, 0));
    }

    #[test]
    fn session_fences_unsent_ranges_and_reconnect_discards_correlations() {
        let mut window = Window::new(10, 2);
        let id = RequestId::from_bytes([1; 16]);
        assert!(!window.accepts(id, 10, 11, 10));
        window.sent(sent(1, 10, 14, 64));
        assert!(!window.accepts(id, 9, 14, 10));
        assert!(!window.accepts(id, 11, 14, 10));
        assert!(!window.accepts(id, 10, 15, 10));
        assert!(window.accepts(id, 10, 12, 10));
        window.confirm(12, 32);
        let retry = Window::new(12, 1);
        assert_eq!(retry.next(), 12);
        assert_eq!(retry.bytes, 0);
        assert!(!retry.correlates(RequestId::from_bytes([1; 16])));
        assert!(!retry.accepts(id, 10, 14, 12));
    }

    #[test]
    fn range_past_the_confirmed_prefix_is_neither_accepted_nor_unsent() {
        let mut window = Window::new(10, 2);
        window.sent(sent(1, 10, 14, 64));
        window.sent(sent(2, 14, 17, 48));
        let first = RequestId::from_bytes([1; 16]);
        let second = RequestId::from_bytes([2; 16]);
        assert!(window.skips(second, 14, 17, 10));
        assert!(!window.accepts(second, 14, 17, 10));
        assert!(!window.skips(first, 10, 14, 10));
        assert!(!window.skips(second, 14, 18, 10));
        assert!(!window.skips(second, 14, 14, 10));
    }

    #[test]
    fn refused_request_waits_for_earlier_confirmation() {
        let mut window = Window::new(0, 3);
        window.sent(sent(1, 0, 1, 10));
        window.sent(sent(2, 1, 2, 10));
        window.sent(sent(3, 2, 3, 10));
        let id = |value| RequestId::from_bytes([value; 16]);
        assert!(window.has_prior(id(2)));
        assert!(window.precedes(id(2), id(3)));
        assert!(!window.precedes(id(3), id(2)));
        window.confirm(1, 10);
        assert!(!window.has_prior(id(2)));
    }

    #[test]
    fn one_reply_can_span_consecutive_requests_it_names() {
        let mut window = Window::new(10, 2);
        window.sent(sent(1, 10, 11, 10));
        window.sent(sent(2, 11, 12, 10));
        let first = RequestId::from_bytes([1; 16]);
        let second = RequestId::from_bytes([2; 16]);
        // The named request must hold part of the range.
        assert!(!window.accepts(second, 10, 11, 10));
        assert!(!window.skips(first, 11, 12, 10));
        assert!(window.accepts(first, 10, 11, 10));
        assert!(window.accepts(first, 10, 12, 10));
        assert!(window.accepts(second, 10, 12, 10));
        assert!(window.skips(second, 11, 12, 10));
        // Never past the sent end or before the oldest unconfirmed request.
        assert!(!window.accepts(first, 10, 13, 10));
        window.confirm(11, 10);
        assert!(!window.accepts(second, 10, 12, 11));
        assert!(window.accepts(second, 11, 12, 11));
        window.confirm(12, 10);
        assert!(window.is_empty());
    }
}
