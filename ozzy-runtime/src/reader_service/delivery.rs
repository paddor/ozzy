//! Subscription state shared by socket-owned and multiplexed reader adapters.

use super::{Failure, ReadScheduler};
use ozzy_proto::{
    Envelope,
    nack::code,
    reader::{self, Source, Subscribe},
};

/// One subscription as the partition's leader serves it.
#[derive(Debug)]
pub(crate) struct Delivery<C> {
    /// The envelope of its newest SUBSCRIBE. Replies answer it, and record
    /// frames go to its session.
    pub(crate) request: Envelope,
    pub(crate) subscribe: Subscribe,
    pub(crate) source: Source,
    pub(crate) cursor: C,
    /// The offset after the last record sent. A start other than an offset
    /// leaves it 0 until the cursor has resolved it.
    pub(crate) next: u64,
    pub(crate) schedule: ReadScheduler,
    received: Option<u64>,
    processed: Option<u64>,
}

impl<C> Delivery<C> {
    pub(crate) fn new(request: Envelope, subscribe: Subscribe, source: Source, cursor: C) -> Self {
        Self {
            request,
            next: match subscribe.start {
                reader::Start::Offset(offset) => offset,
                _ => 0,
            },
            subscribe,
            source,
            cursor,
            schedule: ReadScheduler::new(),
            received: None,
            processed: None,
        }
    }

    /// Keep an ACK's offsets. One for another generation or source is ignored.
    pub(crate) fn observe(&mut self, ack: reader::Ack) -> Result<(), Failure> {
        if ack.subscription != self.subscribe.subscription || ack.source != self.source {
            return Ok(());
        }
        // An ACK past what this subscription delivered.
        if ack.received.is_some_and(|offset| offset >= self.next) {
            return Err(Failure::new(code::INVALID_POSITION));
        }
        self.received = self.received.max(ack.received);
        self.processed = self.processed.max(ack.processed);
        Ok(())
    }
}
