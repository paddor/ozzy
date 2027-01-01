//! What is known of one transactional ID, and what its producer may do.
//!
//! The state is what the partition's records say, one after the other. A
//! request either has its answer in the state, or needs a decision first: a
//! record, which changes the state once it is read back.

use super::held::{Held, Room};
use super::order::{Span, after, distance};
use super::record::{Decision, Idle, Staged, What};
use crate::api::{error, sentinel};
use bytes::Bytes;
use ozzy::MessageId;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

/// The last epoch a producer ID is given. The one after it fences that one.
const LAST_EPOCH: i16 = i16::MAX - 1;

/// Something of each partition, by topic.
pub type Partitions<T> = BTreeMap<String, BTreeMap<i32, T>>;

/// What a request comes to.
#[derive(Debug, PartialEq, Eq)]
pub enum Step<T> {
    /// This is its answer.
    Answer(T),
    /// This has to be decided first.
    Decide(What),
    /// The state has to change first.
    Wait,
}

/// The producer a request says it comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct By {
    /// Its ID.
    pub producer: i64,
    /// Its epoch.
    pub epoch: i16,
}

/// Where a record is in its partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Place {
    /// Its offset.
    pub offset: u64,
    /// The bytes of the partition before it.
    pub bytes: u64,
    /// Its message ID.
    pub message: MessageId,
}

/// One transactional ID.
#[derive(Debug)]
pub struct Producer {
    idle: Idle,
    /// The number of the last decision.
    number: u64,
    /// The message ID of its record.
    decided: MessageId,
    /// When it was made, in Unix milliseconds.
    time: i64,
    /// Where the record is that says all of the state while it is idle.
    at: Place,
    phase: Phase,
    /// The sequence that comes next in each partition, as far as it is known:
    /// earlier ones were in earlier transactions of the same epoch.
    next: Partitions<i32>,
    /// Whether all of the epoch is known, so the sequences of a partition that
    /// `next` does not have start with zero.
    whole: bool,
}

#[derive(Debug)]
enum Phase {
    /// No transaction.
    Idle,
    /// The transaction takes records and groups. If all it staged is at hand,
    /// it is held.
    Open(Transaction, Option<Held>),
    /// What the transaction staged is on its way.
    Ended {
        commit: bool,
        /// Where its end is.
        end: Place,
        transaction: Transaction,
        held: Option<Held>,
    },
    /// The transaction is over. That is not read back yet.
    Over { committed: bool },
}

/// A transaction that is not over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transaction {
    /// Where its first record is.
    pub start: Place,
    /// When it began, in Unix milliseconds.
    pub since: i64,
    /// The producer it is of.
    pub by: By,
    /// The groups whose offsets it commits.
    pub groups: BTreeSet<String>,
    /// What it staged.
    pub spans: Partitions<Span>,
    /// Whether a sequence was left out, so it cannot be committed.
    pub broken: bool,
}

/// A transaction that ended, to bring to its topics.
#[derive(Debug)]
pub struct Ended {
    /// The transactional ID.
    pub id: String,
    /// The number of the decision that ended it.
    pub number: u64,
    /// Whether it was committed, not aborted.
    pub commit: bool,
    /// The producer's epoch from then on.
    pub epoch: i16,
    /// The offset of its end.
    pub end: u64,
    /// The transaction.
    pub transaction: Transaction,
    /// All it staged, unless that has to be read again.
    pub held: Option<Held>,
    /// How often it may have been brought there, at least in part.
    pub tries: u32,
}

impl Producer {
    /// The state that `idle` alone says, by the record of `decision` at `at`.
    pub const fn new(idle: Idle, decision: &Decision, at: Place) -> Self {
        Self {
            idle,
            number: decision.number,
            decided: at.message,
            time: decision.time,
            at,
            phase: Phase::Idle,
            next: BTreeMap::new(),
            whole: decision.number == 1,
        }
    }

    /// Whether `decision` drops the ID.
    pub fn drops(&self, decision: &Decision) -> bool {
        matches!((&decision.what, &self.phase), (What::Forget, Phase::Idle))
            && decision.number == self.number + 1
    }

    /// The number that a decision about the ID needs now, behind the one that
    /// says that the last transaction is over.
    pub const fn next_number(&self) -> u64 {
        match self.phase {
            Phase::Over { .. } => self.number + 2,
            _ => self.number + 1,
        }
    }

    /// Take `decision`, by its record at `at`. `false` if it does not follow the
    /// last one: another came first. What a transaction that it begins stages
    /// is held in `room`.
    pub fn decide(&mut self, decision: &Decision, at: Place, room: Option<&Rc<Room>>) -> bool {
        if decision.number == self.number
            && matches!((&decision.what, &self.phase), (What::Idle(_), Phase::Idle))
        {
            // Said again, before its first record goes.
            self.at = at;
            return false;
        }
        if decision.number != self.number + 1 {
            return false;
        }
        let taken = match (&decision.what, &self.phase) {
            (What::Open { group }, Phase::Idle) => {
                let transaction = self.begin(group.as_deref(), decision.time, at);
                self.phase = Phase::Open(transaction, room.cloned().map(Held::new));
                true
            }
            (what, _) => self.take(what, at),
        };
        if !taken {
            return false;
        }
        (self.number, self.decided, self.time) = (decision.number, at.message, decision.time);
        true
    }

    fn begin(&self, group: Option<&str>, time: i64, at: Place) -> Transaction {
        Transaction {
            start: at,
            since: time,
            by: self.by(),
            groups: group.into_iter().map(str::to_owned).collect(),
            spans: BTreeMap::new(),
            broken: false,
        }
    }

    /// Take a decision other than the first [`What::Open`] of a transaction.
    /// `false` if it does not follow from the phase.
    fn take(&mut self, what: &What, at: Place) -> bool {
        match (what, &mut self.phase) {
            (What::Idle(idle), Phase::Idle | Phase::Ended { .. } | Phase::Over { .. }) => {
                if (idle.producer, idle.epoch) != (self.idle.producer, self.idle.epoch) {
                    self.next.clear();
                    self.whole = true;
                }
                (self.idle, self.at, self.phase) = (*idle, at, Phase::Idle);
            }
            (What::Open { group }, Phase::Open(transaction, _)) => {
                transaction.groups.extend(group.clone());
            }
            (What::End { commit, epoch }, Phase::Open(transaction, held)) => {
                // Those of an aborted transaction are used up too: its epoch can
                // go on.
                for (topic, spans) in &transaction.spans {
                    let next = self.next.entry(topic.clone()).or_default();
                    next.extend(spans.iter().map(|(number, span)| (*number, span.end)));
                }
                self.idle.epoch = *epoch;
                self.phase = Phase::Ended {
                    commit: *commit,
                    end: at,
                    transaction: transaction.clone(),
                    held: held.take().filter(|_| *commit),
                };
            }
            _ => return false,
        }
        true
    }

    /// Take a staged record of these `parts`. It counts if it is of the open
    /// transaction and did not come before. Gives the sequence that should have
    /// come, if one is missing.
    pub fn stage(&mut self, staged: &Staged<'_>, parts: &[Bytes]) -> Option<i32> {
        let Phase::Open(transaction, held) = &mut self.phase else {
            return None;
        };
        let (producer, sequence) = (staged.producer, staged.producer.sequence);
        if (producer.id, producer.epoch) != (transaction.by.producer, transaction.by.epoch) {
            return None;
        }
        let spans = transaction.spans.get(staged.topic);
        let span = spans.and_then(|spans| spans.get(&staged.partition));
        let earlier = self.next.get(staged.topic);
        let earlier = earlier.and_then(|next| next.get(&staged.partition));
        let next = span.map(|span| span.end).or(earlier.copied());
        let next = next.or(self.whole.then_some(0)).unwrap_or(sequence);
        // One that came before has no distance.
        let missing = distance(next, sequence)? > 0;
        if missing {
            transaction.broken = true;
            *held = None;
        }
        if !transaction.spans.contains_key(staged.topic) {
            (transaction.spans).insert(staged.topic.to_owned(), BTreeMap::new());
        }
        if let Some(spans) = transaction.spans.get_mut(staged.topic) {
            let span = (spans.entry(staged.partition)).or_insert_with(|| Span::one(sequence));
            span.end = after(sequence, 1);
        }
        if held.as_mut().is_some_and(|held| !held.keep(parts)) {
            *held = None;
        }
        missing.then_some(next)
    }

    /// The number of the last decision, if that ended a transaction which is
    /// not over.
    pub const fn ended(&self) -> Option<u64> {
        match self.phase {
            Phase::Ended { .. } => Some(self.number),
            _ => None,
        }
    }

    /// The transaction of this `id` that ended with decision `number`, to bring
    /// to its topics. What is held of it is given once.
    pub fn work(&mut self, id: &str, number: u64, tries: u32) -> Option<Ended> {
        let Phase::Ended {
            commit,
            end,
            transaction,
            held,
        } = &mut self.phase
        else {
            return None;
        };
        (self.number == number).then(|| Ended {
            id: id.to_owned(),
            number,
            commit: *commit,
            epoch: self.idle.epoch,
            end: end.offset,
            transaction: transaction.clone(),
            held: held.take(),
            tries,
        })
    }

    /// The transaction that ended with decision `number` is over, and was
    /// `committed` in the end. `false` if that is known.
    pub fn over(&mut self, number: u64, committed: bool) -> bool {
        let over = self.ended() == Some(number);
        if over {
            self.phase = Phase::Over { committed };
        }
        over
    }

    /// What says, made at `wall` Unix ms, that the last transaction is over, as
    /// long as no record does.
    pub const fn closing(&self, wall: i64) -> Option<Decision> {
        let Phase::Over { committed } = self.phase else {
            return None;
        };
        Some(Decision {
            number: self.number + 1,
            time: wall,
            what: What::Idle(Idle {
                committed: Some(committed),
                ..self.idle
            }),
        })
    }

    /// What is due at `wall` Unix ms, by the number it has.
    pub fn due(&self, wall: i64, written: u64, bounds: &Bounds) -> Option<Decision> {
        let decide = |number, what| Decision {
            number,
            time: wall,
            what,
        };
        match &self.phase {
            Phase::Idle if self.time.saturating_add(bounds.idle_ms) <= wall => {
                Some(decide(self.number + 1, What::Forget))
            }
            Phase::Idle if written - self.at.bytes > bounds.repeat_bytes => Some(Decision {
                number: self.number,
                time: self.time,
                what: What::Idle(self.idle),
            }),
            Phase::Open(transaction, _) => {
                let timeout = i64::from(self.idle.timeout_ms);
                let late = transaction.since.saturating_add(timeout) <= wall;
                let long = written - transaction.start.bytes > bounds.open_bytes;
                (late || long).then(|| decide(self.number + 1, self.abort()))
            }
            Phase::Idle | Phase::Ended { .. } | Phase::Over { .. } => None,
        }
    }

    /// Abort the transaction, and refuse whatever its producer sends later.
    const fn abort(&self) -> What {
        What::End {
            commit: false,
            epoch: self.idle.epoch.saturating_add(1),
        }
    }

    /// The producer as its requests name it.
    const fn by(&self) -> By {
        By {
            producer: self.idle.producer,
            epoch: self.idle.epoch,
        }
    }

    fn check(&self, by: By) -> Result<(), i16> {
        if by.producer != self.idle.producer {
            Err(error::INVALID_PRODUCER_ID_MAPPING)
        } else if by.epoch != self.idle.epoch {
            Err(error::PRODUCER_FENCED)
        } else {
            Ok(())
        }
    }
}

/// What makes a decision due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// How long an ID may be idle, in milliseconds.
    pub idle_ms: i64,
    /// Bytes that may come after an idle ID's record before it is written again.
    pub repeat_bytes: u64,
    /// Bytes that may come after a transaction's first record before it is
    /// aborted.
    pub open_bytes: u64,
}

/// The state `id` has for a request of `by`, or the code that refuses it.
fn known(state: Option<&Producer>, by: By) -> Result<&Producer, i16> {
    let state = state.ok_or(error::INVALID_PRODUCER_ID_MAPPING)?;
    state.check(by)?;
    Ok(state)
}

/// Have the transaction of `by` take `group`, or just begin.
pub fn open(state: Option<&Producer>, by: By, group: Option<&str>) -> Step<i16> {
    let state = match known(state, by) {
        Ok(state) => state,
        Err(code) => return Step::Answer(code),
    };
    match &state.phase {
        Phase::Ended { .. } => Step::Wait,
        Phase::Open(transaction, _)
            if group.is_none_or(|group| transaction.groups.contains(group)) =>
        {
            Step::Answer(error::NONE)
        }
        Phase::Idle | Phase::Over { .. } | Phase::Open(..) => Step::Decide(What::Open {
            group: group.map(str::to_owned),
        }),
    }
}

/// End the transaction of `by`. Answered once all of it is where it belongs, so
/// a producer that heard of its commit can read it, and it cannot be lost. One
/// that is broken is aborted, whatever its producer wants.
pub fn end(state: Option<&Producer>, by: By, commit: bool) -> Step<i16> {
    let state = match known(state, by) {
        Ok(state) => state,
        Err(code) => return Step::Answer(code),
    };
    let ended = match &state.phase {
        Phase::Open(transaction, _) => {
            return Step::Decide(What::End {
                commit: commit && !transaction.broken,
                epoch: by.epoch,
            });
        }
        Phase::Ended { commit: ended, .. } if *ended == commit => return Step::Wait,
        Phase::Ended { .. } => None,
        Phase::Over { committed } => Some(*committed),
        Phase::Idle => state.idle.committed,
    };
    // A producer that got no answer asks again.
    Step::Answer(if ended == Some(commit) {
        error::NONE
    } else {
        error::INVALID_TXN_STATE
    })
}

/// A request for the producer ID and epoch of a transactional ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Init {
    /// How long its transactions may take, in milliseconds.
    pub timeout_ms: i32,
    /// The producer that wants a new epoch, if it had one.
    pub by: Option<By>,
    /// A producer ID that nobody has, in case it needs one.
    pub fresh: i64,
    /// Whether the producer's own transaction is aborted first, which raises its
    /// epoch by one.
    pub aborted: bool,
}

impl Init {
    /// One step, after the decision with the message ID `sent`, if one was made
    /// for it. The answer is a code, and the producer.
    pub fn step(
        &mut self,
        state: Option<&Producer>,
        sent: Option<MessageId>,
    ) -> Step<Result<By, i16>> {
        let Some(state) = state else {
            return Step::Decide(What::Idle(Idle::new(self.fresh, self.timeout_ms)));
        };
        let idle = state.idle;
        if let Phase::Idle = state.phase
            && idle.committed.is_none()
        {
            let again = |by: By| by.producer == idle.producer && by.epoch == idle.before;
            if sent == Some(state.decided) || self.by.is_some_and(again) {
                return Step::Answer(Ok(state.by()));
            }
        }
        let current = |by: By| {
            let raised = self.aborted && by.epoch.saturating_add(1) == idle.epoch;
            by.producer == idle.producer && (by.epoch == idle.epoch || raised)
        };
        if self.by.is_some_and(|by| !current(by)) {
            return Step::Answer(Err(error::PRODUCER_FENCED));
        }
        match state.phase {
            Phase::Ended { .. } => Step::Wait,
            Phase::Open(..) => {
                self.aborted = true;
                Step::Decide(state.abort())
            }
            Phase::Idle | Phase::Over { .. } if idle.epoch >= LAST_EPOCH => {
                Step::Decide(What::Idle(Idle::new(self.fresh, self.timeout_ms)))
            }
            Phase::Idle | Phase::Over { .. } => Step::Decide(What::Idle(Idle {
                producer: idle.producer,
                epoch: idle.epoch + 1,
                before: (self.by).map_or(sentinel::NO_PRODUCER_EPOCH, |by| by.epoch),
                timeout_ms: self.timeout_ms,
                committed: None,
            })),
        }
    }
}
