//! The transactional IDs of one partition of the transactions topic, without
//! I/O.
//!
//! What counts is what the partition says, and the ledger reads all of it, its
//! own records too. A request that needs a decision has the ledger write it,
//! and looks again once the ledger has read it back: another gateway that still
//! took itself for the coordinator may have written one before it. One decision
//! per ID is on its way at a time. Only what says that a transaction is over
//! may have one behind it, for nobody waits for that.

use super::held::Room;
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

/// The decisions that are on their way for an ID, and who waits for news of the
/// ID.
#[derive(Debug, Default)]
struct Waiting {
    /// The one that a request or the time asked for.
    sent: Option<MessageId>,
    /// The one before it, that the last transaction is over.
    closing: Option<MessageId>,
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
    /// IDs whose transaction ended and is not on its way to its topics, the
    /// number of the decision that ended it, and how often it may have been
    /// brought there.
    ended: VecDeque<(String, u64, u32)>,
    /// Told when there are any.
    work: Rc<DataSignal>,
    /// Where small transactions are held.
    room: Rc<Room>,
}

impl Ledger {
    /// A ledger without IDs that tells `work` of transactions that ended, and
    /// holds small ones in `room`.
    pub const fn new(limits: Limits, work: Rc<DataSignal>, room: Rc<Room>) -> Self {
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
            room,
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
                self.close(id, time);
                let sent = self.write(id, &Decision { number, time, what });
                self.waiting.entry(id.to_owned()).or_default().sent = Some(sent);
                Some(sent)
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
            let (id, number, tries) = self.ended.pop_front()?;
            let known = self.producers.get_mut(&id);
            if let Some(ended) = known.and_then(|known| known.work(&id, number, tries)) {
                return Some(ended);
            }
        }
    }

    /// The transaction `ended` is over, and was `committed` in the end. Its
    /// producer hears so at once: whoever has to find out again comes to the
    /// same, for what it staged is where it belongs.
    pub fn over(&mut self, ended: &Ended, committed: bool) {
        let known = self.producers.get_mut(&ended.id);
        if known.is_some_and(|known| known.over(ended.number, committed)) {
            self.close(&ended.id, wall());
            self.tell(&ended.id);
        }
    }

    /// Bring the transaction `ended` to its topics once more.
    pub fn again(&mut self, ended: Ended) {
        let tries = ended.tries.saturating_add(1);
        self.ended.push_back((ended.id, ended.number, tries));
    }

    /// Have the partition say that the transaction of `id` is over, if it is and
    /// nothing on its way says so.
    fn close(&mut self, id: &str, wall: i64) {
        let known = self.producers.get(id);
        let Some(decision) = known.and_then(|known| known.closing(wall)) else {
            return;
        };
        let free = |waiting: &Waiting| waiting.closing.is_none() && waiting.sent.is_none();
        if self.waiting.get(id).is_none_or(free) {
            let closing = self.write(id, &decision);
            self.waiting.entry(id.to_owned()).or_default().closing = Some(closing);
        }
    }

    /// Take one record. If it was there `before`, another gateway may have done
    /// what it asks for.
    fn take(&mut self, read: &Record<'_>, before: bool) {
        let at = Place {
            offset: read.offset,
            bytes: self.read,
            message: read.id,
        };
        self.read += read.bytes() + OVERHEAD;
        match record::read(read.parts) {
            Ok(Some(Said::Decision(id, decision))) => self.decided(id, &decision, at, before),
            Ok(Some(Said::Staged(staged))) => {
                let known = self.producers.get_mut(staged.id);
                if let Some(missing) = known.and_then(|known| known.stage(&staged, read.parts)) {
                    eprintln!(
                        "ozzy-kafka: transactional ID {}: topic {} partition {}: its producer \
                         left out sequence {missing}, so the transaction can only be aborted",
                        staged.id, staged.topic, staged.partition
                    );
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

    fn decided(&mut self, id: &str, decision: &Decision, at: Place, before: bool) {
        let changed = match (self.producers.get_mut(id), &decision.what) {
            (Some(known), _) if known.drops(decision) => {
                self.producers.remove(id);
                true
            }
            (Some(known), _) => {
                // What was there before may be long over.
                let room = (!before).then_some(&self.room);
                let changed = known.decide(decision, at, room);
                if changed && let Some(number) = known.ended() {
                    self.ended
                        .push_back((id.to_owned(), number, u32::from(before)));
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
        } else if waiting.closing == Some(at.message) {
            waiting.closing = None;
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
        if waiting.sent.is_none() && waiting.closing.is_none() {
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
        // One that was not may still land. Then it counts, or one with its
        // number came first.
        if offset.is_none()
            && let Some(waiting) = self.waiting.get_mut(&id)
        {
            for sent in [&mut waiting.sent, &mut waiting.closing] {
                sent.take_if(|sent| *sent == message);
            }
            self.tell(&id);
        }
    }

    /// End transactions that take too long, close those that are over, and
    /// repeat or drop IDs that are idle.
    fn sweep(&mut self, wall: i64) {
        let bounds = self.limits.bounds();
        let (mut due, mut over) = (Vec::new(), Vec::new());
        for (id, known) in &self.producers {
            if (self.waiting.get(id)).is_some_and(|waiting| waiting.sent.is_some()) {
                continue;
            }
            if let Some(decision) = known.due(wall, self.read, &bounds) {
                due.push((id.clone(), decision));
            } else if known.closing(wall).is_some() {
                over.push(id.clone());
            }
        }
        for (id, decision) in due {
            let sent = self.write(&id, &decision);
            self.waiting.entry(id).or_default().sent = Some(sent);
        }
        for id in over {
            self.close(&id, wall);
        }
    }
}

#[cfg(test)]
mod tests;
