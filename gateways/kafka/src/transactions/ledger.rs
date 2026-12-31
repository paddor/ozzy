//! The transactional IDs of one partition of the transactions topic, without
//! I/O.
//!
//! What counts is what the partition says, and the ledger reads all of it, its
//! own records too. A request that needs a decision has the ledger write it,
//! and looks again once the ledger has read it back: another gateway that still
//! took itself for the coordinator may have written one before it. One decision
//! per ID is on its way at a time.

use super::producer::{Bounds, Ended, Place, Producer, Step};
use super::record::{self, Decision, Said, What};
use crate::api::error;
use crate::coordinator::OVERHEAD;
use crate::leading::{Kept, Record, wall};
use crate::writing::Outgoing;
use ozzy::MessageId;
use ozzy_io::signal::DataSignal;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

/// Bounds of a ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Transactional IDs of one partition.
    pub ids: usize,
    /// How long an ID may be without transactions before it is dropped
    /// (`transactional.id.expiration.ms`).
    pub idle: Duration,
    /// Retention bytes of a partition of the transactions topic. The record of
    /// an idle ID is written again once a quarter of them came after it, and a
    /// transaction is aborted once half of them came after its first.
    pub retention_bytes: u64,
}

impl Limits {
    fn bounds(&self) -> Bounds {
        Bounds {
            idle_ms: i64::try_from(self.idle.as_millis()).unwrap_or(i64::MAX),
            repeat_bytes: self.retention_bytes / 4,
            open_bytes: self.retention_bytes / 2,
        }
    }
}

/// What a request comes to.
#[derive(Debug)]
pub enum Asked<T> {
    /// This is its answer.
    Answer(T),
    /// It has to look again once this tells it to, and has sent a decision with
    /// this message ID, if any.
    Later(oneshot::Receiver<()>, Option<MessageId>),
}

/// The decision that is on its way for an ID, and who waits for news of the ID.
#[derive(Debug, Default)]
struct Waiting {
    sent: Option<MessageId>,
    asking: Vec<oneshot::Sender<()>>,
}

/// The transactional IDs of one partition.
#[derive(Debug)]
pub struct Ledger {
    limits: Limits,
    producers: BTreeMap<String, Producer>,
    waiting: BTreeMap<String, Waiting>,
    /// Bytes counted for every record read from the partition.
    read: u64,
    /// Decisions not sent yet.
    queue: Vec<Outgoing>,
    /// The ID and the message ID of each that is not answered yet.
    unanswered: BTreeMap<u64, (String, MessageId)>,
    next: u64,
    /// IDs whose transaction ended and is not on its way to its topics, and
    /// whether some of it may be there already.
    ended: VecDeque<(String, bool)>,
    /// Told when there are any.
    work: Rc<DataSignal>,
    /// What became of transactions whose last decision is not read back yet, by
    /// ID and number.
    over: BTreeMap<String, (u64, bool)>,
}

impl Ledger {
    /// A ledger without IDs that tells `work` of transactions that ended.
    pub const fn new(limits: Limits, work: Rc<DataSignal>) -> Self {
        Self {
            limits,
            producers: BTreeMap::new(),
            waiting: BTreeMap::new(),
            read: 0,
            queue: Vec::new(),
            unanswered: BTreeMap::new(),
            next: 0,
            ended: VecDeque::new(),
            work,
            over: BTreeMap::new(),
        }
    }

    /// Look with `step` whether the state of `id` answers a request. If it takes
    /// a decision, that is written, unless another one is on its way.
    pub fn ask<T>(
        &mut self,
        id: &str,
        step: impl FnOnce(Option<&Producer>) -> Step<T>,
    ) -> Result<Asked<T>, i16> {
        let known = self.producers.get(id);
        let what = match step(known) {
            Step::Answer(answer) => return Ok(Asked::Answer(answer)),
            Step::Decide(what) => Some(what),
            Step::Wait => None,
        };
        if known.is_none() && self.producers.len() >= self.limits.ids {
            return Err(error::COORDINATOR_NOT_AVAILABLE);
        }
        let free = (self.waiting.get(id)).is_none_or(|waiting| waiting.sent.is_none());
        let sent = match what {
            Some(what) if free => {
                let number = known.map_or(1, Producer::next_number);
                let time = wall();
                Some(self.write(id, &Decision { number, time, what }))
            }
            _ => None,
        };
        let (tell, told) = oneshot::channel();
        let waiting = self.waiting.entry(id.to_owned()).or_default();
        waiting.asking.push(tell);
        Ok(Asked::Later(told, sent))
    }

    fn write(&mut self, id: &str, decision: &Decision) -> MessageId {
        let (number, message) = (self.next, MessageId::new());
        self.next += 1;
        self.unanswered.insert(number, (id.to_owned(), message));
        self.waiting.entry(id.to_owned()).or_default().sent = Some(message);
        self.queue.push(Outgoing {
            id: number,
            message,
            parts: vec![record::decision(id, decision)],
        });
        message
    }

    /// The next transaction to bring to its topics.
    pub fn work(&mut self) -> Option<Ended> {
        loop {
            let (id, resumed) = self.ended.pop_front()?;
            let known = self.producers.get(&id);
            if let Some(ended) = known.and_then(|known| known.ended(&id, resumed)) {
                return Some(ended);
            }
        }
    }

    /// The transaction `ended` is over, and was `committed` in the end.
    pub fn over(&mut self, ended: &Ended, committed: bool) {
        (self.over).insert(ended.id.clone(), (ended.number, committed));
        self.close(&ended.id);
    }

    /// Bring the transaction `ended` to its topics once more.
    pub fn again(&mut self, ended: Ended) {
        self.ended.push_back((ended.id, true));
    }

    /// Decide that the transaction of `id` is over, if it is and nothing else is
    /// on its way.
    fn close(&mut self, id: &str) {
        let Some((number, committed)) = self.over.get(id).copied() else {
            return;
        };
        let ended = |known: &&Producer| known.next_number() == number + 1;
        let Some(known) = self.producers.get(id).filter(ended) else {
            // Read back already.
            self.over.remove(id);
            return;
        };
        let free = (self.waiting.get(id)).is_none_or(|waiting| waiting.sent.is_none());
        if free {
            let decision = Decision {
                number: number + 1,
                time: wall(),
                what: known.over(committed),
            };
            self.write(id, &decision);
        }
    }

    /// Take one record. What it ends may be `resumed`.
    fn take(&mut self, read: &Record<'_>, resumed: bool) {
        let at = Place {
            offset: read.offset,
            bytes: self.read,
            message: read.id,
        };
        self.read += read.bytes() + OVERHEAD;
        match record::read(read.parts) {
            Ok(Some(Said::Decision(id, decision))) => self.decided(id, &decision, at, resumed),
            Ok(Some(Said::Staged(staged))) => {
                if let Some(known) = self.producers.get_mut(staged.id) {
                    known.stage(&staged);
                }
            }
            Ok(None) => {}
            Err(_) => {
                eprintln!(
                    "ozzy-kafka: topic {} offset {}: damaged record skipped",
                    super::NAME,
                    read.offset
                );
            }
        }
    }

    fn decided(&mut self, id: &str, decision: &Decision, at: Place, resumed: bool) {
        let changed = match (self.producers.get_mut(id), &decision.what) {
            (Some(known), _) if known.drops(decision) => {
                self.producers.remove(id);
                true
            }
            (Some(known), what) => {
                let changed = known.decide(decision, at);
                if changed && matches!(what, What::End { .. }) {
                    self.ended.push_back((id.to_owned(), resumed));
                }
                changed
            }
            (None, What::Idle(idle)) => {
                let known = Producer::new(*idle, decision, at);
                self.producers.insert(id.to_owned(), known);
                true
            }
            (None, _) => false,
        };
        let Some(waiting) = self.waiting.get_mut(id) else {
            return;
        };
        let own = waiting.sent == Some(at.message);
        if own {
            waiting.sent = None;
        }
        if own || changed {
            self.tell(id);
        }
    }

    /// Have the requests that wait for news of `id` look again.
    fn tell(&mut self, id: &str) {
        let Some(waiting) = self.waiting.get_mut(id) else {
            return;
        };
        for asking in waiting.asking.drain(..) {
            let _ = asking.send(());
        }
        if waiting.sent.is_none() {
            self.waiting.remove(id);
        }
    }
}

impl Kept for Ledger {
    fn load(&mut self, _now: Instant, read: &Record<'_>) {
        self.take(read, true);
    }

    fn follow(&mut self, _now: Instant, read: &Record<'_>) {
        self.take(read, false);
    }

    /// Asked for after all that is read, so it tells of the transactions that
    /// ended too.
    fn take_writes(&mut self) -> Vec<Outgoing> {
        if !self.ended.is_empty() {
            self.work.mark();
        }
        std::mem::take(&mut self.queue)
    }

    /// One that was confirmed counts once it is read back.
    fn written(&mut self, _now: Instant, id: u64, offset: Option<u64>) {
        let Some((id, message)) = self.unanswered.remove(&id) else {
            return;
        };
        if offset.is_none()
            && let Some(waiting) = self.waiting.get_mut(&id)
            && waiting.sent == Some(message)
        {
            // It may still land. Then it counts, or one with its number came
            // first.
            waiting.sent = None;
            self.tell(&id);
        }
    }

    /// End transactions that take too long, close those that are over, and
    /// repeat or drop IDs that are idle.
    fn sweep(&mut self, wall: i64) {
        let bounds = self.limits.bounds();
        let mut due = Vec::new();
        for (id, known) in &self.producers {
            if (self.waiting.get(id)).is_some_and(|waiting| waiting.sent.is_some()) {
                continue;
            }
            if let Some(decision) = known.due(wall, self.read, &bounds) {
                due.push((id.clone(), decision));
            }
        }
        for (id, decision) in due {
            self.write(&id, &decision);
        }
        for id in self.over.keys().cloned().collect::<Vec<_>>() {
            self.close(&id);
        }
    }
}

#[cfg(test)]
mod tests;
