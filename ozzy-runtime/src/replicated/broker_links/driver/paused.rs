//! Broker connections held back because a reader has no room.
//!
//! All readers get a broker's records over one connection, in order. A record
//! frame whose reader is full waits in front of everybody else's. A reader
//! that is read makes room at once. One that nobody reads would hold up the
//! others for good, and what they wait for may be why nobody reads it. So
//! after a moment its replay ends, once another reader waits for records.

use super::super::BrokerLinkError;
use super::super::readers::{Inbox, Registry};
use omq_tokio::ReceiveLane;
use ozzy_proto::NodeId;
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::Duration,
};

/// How long a full reader may hold up the others.
pub(super) const PATIENCE: Duration = Duration::from_millis(50);

/// A broker's connection, with a frame in front that its reader refused.
pub(super) struct Source {
    pub(super) lane: ReceiveLane,
    reader: Weak<Inbox>,
    /// When the reader first refused that frame.
    since: Duration,
    /// When a request to end the replay expires, if one is on its way.
    asked: Option<Duration>,
}

#[derive(Default)]
pub(super) struct Paused {
    sources: BTreeMap<NodeId, Source>,
    /// A source paused since the last capacity wait was raised.
    pub(super) again: bool,
}

impl Paused {
    pub(super) fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    /// `reader` refused the frame now in front of `broker`'s `lane`.
    pub(super) fn pause(
        &mut self,
        broker: NodeId,
        lane: ReceiveLane,
        reader: &Arc<Inbox>,
        now: Duration,
    ) {
        let reader = Arc::downgrade(reader);
        let source = Source {
            lane,
            reader,
            since: now,
            asked: None,
        };
        self.sources.insert(broker, source);
        self.again = true;
    }

    /// Every paused source, to try each again.
    pub(super) fn take(&mut self) -> BTreeMap<NodeId, Source> {
        std::mem::take(&mut self.sources)
    }

    /// `source` had nothing to try.
    pub(super) fn keep(&mut self, broker: NodeId, source: Source) {
        self.sources.insert(broker, source);
    }

    /// The frame in front of `source` was tried again. If it was refused
    /// again, its reader has been full all along.
    pub(super) fn tried(&mut self, broker: NodeId, source: &Source) {
        if let Some(paused) = self.sources.get_mut(&broker) {
            paused.since = source.since;
            paused.asked = source.asked;
        }
    }

    /// End the replay of every reader that has been full for too long. `end`
    /// asks the broker, and says when to look again.
    pub(super) fn end_overdue(
        &mut self,
        readers: &Registry,
        now: Duration,
        mut end: impl FnMut(NodeId, &Inbox) -> Result<Duration, BrokerLinkError>,
    ) -> Result<(), BrokerLinkError> {
        for (&broker, source) in &mut self.sources {
            if source.due(broker, readers).is_some_and(|due| now >= due)
                && let Some(reader) = source.reader.upgrade()
            {
                source.asked = Some(end(broker, &reader)?);
            }
        }
        Ok(())
    }

    /// When [`Self::end_overdue`] next ends a replay, if nothing changes.
    pub(super) fn deadline(&self, readers: &Registry) -> Option<Duration> {
        (self.sources.iter())
            .filter_map(|(&broker, source)| source.due(broker, readers))
            .min()
    }
}

impl Source {
    /// When the replay of the full reader ends. `None` while no other reader
    /// waits for records of `broker`.
    fn due(&self, broker: NodeId, readers: &Registry) -> Option<Duration> {
        let reader = self.reader.upgrade()?;
        readers
            .others_wait(broker, reader.id)
            .then(|| self.asked.unwrap_or(self.since.saturating_add(PATIENCE)))
    }
}
