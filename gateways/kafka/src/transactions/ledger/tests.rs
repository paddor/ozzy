//! What requests, other gateways and time do to a transactional ID.

use super::*;
use crate::api::sentinel;
use crate::batch::Producer as Sender;
use crate::transactions::producer::{By, Init, end, open};
use crate::transactions::record::{Idle, Staged};
use bytes::Bytes;

const LIMITS: Limits = Limits {
    ids: 3,
    idle: Duration::from_secs(1000),
    retention_bytes: 1 << 20,
};

/// A partition and the ledgers of gateways that read it.
struct Log {
    records: Vec<(MessageId, Vec<Bytes>)>,
}

impl Log {
    const fn new() -> Self {
        Self {
            records: Vec::new(),
        }
    }

    /// Append `parts`, and have each of `readers` read them.
    fn append(&mut self, message: MessageId, parts: Vec<Bytes>, readers: &mut [&mut Ledger]) {
        let offset = self.records.len() as u64;
        for reader in readers {
            let read = Record {
                offset,
                id: message,
                parts: &parts,
            };
            reader.follow(Instant::now(), &read);
        }
        self.records.push((message, parts));
    }

    /// Store what `ledger` writes, and have it read that.
    fn flush(&mut self, ledger: &mut Ledger) -> usize {
        let writes = ledger.take_writes();
        let count = writes.len();
        for write in writes {
            let offset = self.records.len() as u64;
            ledger.written(Instant::now(), write.id, Some(offset));
            self.append(write.message, write.parts, &mut [ledger]);
        }
        count
    }

    /// Append `decision` about "tx" as another gateway does.
    fn decide(&mut self, number: u64, time: i64, what: What, readers: &mut [&mut Ledger]) {
        let decision = Decision { number, time, what };
        let parts = vec![record::decision("tx", &decision)];
        self.append(MessageId::new(), parts, readers);
    }

    /// Append a record that `by` stages for partition 0 of "t".
    fn stage(&mut self, by: By, sequence: i32, readers: &mut [&mut Ledger]) {
        let header = Staged {
            id: "tx",
            producer: Sender {
                id: by.producer,
                epoch: by.epoch,
                sequence,
            },
            topic: "t",
            partition: 0,
        };
        let parts = vec![record::staged(&header), Bytes::from_static(b"r")];
        self.append(MessageId::new(), parts, readers);
    }

    /// The ledger of a gateway that takes over and reads all of it.
    fn loaded(&self) -> Ledger {
        let mut ledger = ledger();
        for (offset, (id, parts)) in (0..).zip(&self.records) {
            let id = *id;
            ledger.load(Instant::now(), &Record { offset, id, parts });
        }
        ledger
    }

    /// What `step` comes to, with all that has to be decided for it.
    fn ask<T>(
        &mut self,
        ledger: &mut Ledger,
        mut step: impl FnMut(Option<&Producer>, Option<MessageId>) -> Step<T>,
    ) -> T {
        let mut sent = None;
        for _ in 0..8 {
            let made = match ledger.ask("tx", |state| step(state, sent)).unwrap() {
                Asked::Answer(answer) => return answer,
                Asked::Later(_, made) => made,
            };
            sent = made.or(sent);
            self.flush(ledger);
            if let Some(ended) = ledger.work() {
                ledger.over(&ended, ended.commit);
                self.flush(ledger);
            }
        }
        panic!("no answer");
    }

    fn init(&mut self, ledger: &mut Ledger, by: Option<By>, fresh: i64) -> Result<By, i16> {
        let mut init = Init {
            timeout_ms: 60_000,
            by,
            fresh,
            aborted: false,
        };
        self.ask(ledger, |state, sent| init.step(state, sent))
    }

    fn open(&mut self, ledger: &mut Ledger, by: By, group: Option<&str>) -> i16 {
        self.ask(ledger, |state, _| open(state, by, group))
    }

    fn end(&mut self, ledger: &mut Ledger, by: By, commit: bool) -> i16 {
        self.ask(ledger, |state, _| end(state, by, commit))
    }
}

fn ledger() -> Ledger {
    Ledger::new(LIMITS, Rc::default(), Room::new(1 << 20))
}

const fn by(producer: i64, epoch: i16) -> By {
    By { producer, epoch }
}

/// Another gateway with the log so far, and "tx" initialized for producer 7.
fn begun() -> (Log, Ledger, By) {
    let (mut log, mut ledger) = (Log::new(), ledger());
    let first = log.init(&mut ledger, None, 7).unwrap();
    assert_eq!(first, by(7, 0));
    (log, ledger, first)
}

#[test]
fn each_new_producer_of_an_id_fences_the_one_before() {
    let (mut log, mut ledger, first) = begun();
    let second = log.init(&mut ledger, None, 8).unwrap();
    assert_eq!(second, by(7, 1), "the same producer, one epoch later");
    assert_eq!(log.open(&mut ledger, first, None), error::PRODUCER_FENCED);
    let old = log.end(&mut ledger, first, true);
    assert_eq!(old, error::PRODUCER_FENCED);
    let other = log.open(&mut ledger, by(8, 1), None);
    assert_eq!(other, error::INVALID_PRODUCER_ID_MAPPING);
    // A producer raises its own epoch, and hears the same when it asks again.
    let third = log.init(&mut ledger, Some(second), 9);
    assert_eq!(third, Ok(by(7, 2)));
    assert_eq!(log.init(&mut ledger, Some(second), 9), Ok(by(7, 2)));
    let fenced = log.init(&mut ledger, Some(first), 9);
    assert_eq!(fenced, Err(error::PRODUCER_FENCED));
    // Of a gateway that takes over, too.
    let mut next = log.loaded();
    assert_eq!(log.init(&mut next, Some(second), 9), Ok(by(7, 2)));
    assert_eq!(log.open(&mut next, by(7, 2), None), error::NONE);
}

#[test]
fn the_last_epoch_is_followed_by_another_producer_id() {
    let (mut log, mut ledger, _) = begun();
    let idle = Idle {
        epoch: i16::MAX - 1,
        ..Idle::new(7, 60_000)
    };
    log.decide(2, wall(), What::Idle(idle), &mut [&mut ledger]);
    assert_eq!(log.init(&mut ledger, None, 8), Ok(by(8, 0)));
}

#[test]
fn a_transaction_begins_ends_and_tells_its_end_again() {
    let (mut log, mut ledger, first) = begun();
    // Nothing began.
    let none = log.end(&mut ledger, first, true);
    assert_eq!(none, error::INVALID_TXN_STATE);
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    let written = log.records.len();
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    assert_eq!(log.records.len(), written, "open already");
    assert_eq!(log.open(&mut ledger, first, Some("g")), error::NONE);
    assert_eq!(log.records.len(), written + 1, "one more group");
    log.stage(first, 0, &mut [&mut ledger]);
    log.stage(first, 1, &mut [&mut ledger]);
    // An older producer of the ID, and one nobody knows.
    log.stage(by(7, -1), 5, &mut [&mut ledger]);
    log.stage(by(6, 0), 5, &mut [&mut ledger]);
    let Ok(Asked::Later(..)) = ledger.ask("tx", |state| end(state, first, true)) else {
        panic!("decided at once");
    };
    log.flush(&mut ledger);
    let ended = ledger.work().unwrap();
    assert!(ended.commit && ended.tries == 0);
    assert_eq!(ended.transaction.by, first);
    assert_eq!(Vec::from_iter(&ended.transaction.groups), ["g"]);
    let span = ended.transaction.spans["t"][&0];
    assert_eq!((span.first, span.end), (0, 2));
    assert!(ledger.work().is_none(), "one task brings it over");
    // Not answered before all of it is where it belongs.
    let asked = ledger.ask("tx", |state| end(state, first, true));
    assert!(matches!(asked, Ok(Asked::Later(_, None))), "{asked:?}");
    let other = ledger.ask("tx", |state| end(state, first, false));
    let refused = matches!(other, Ok(Asked::Answer(error::INVALID_TXN_STATE)));
    assert!(refused, "{other:?}");
    ledger.over(&ended, true);
    log.flush(&mut ledger);
    assert_eq!(log.end(&mut ledger, first, true), error::NONE, "again");
    let other = log.end(&mut ledger, first, false);
    assert_eq!(other, error::INVALID_TXN_STATE);
}

/// The producer may send records of a transaction again after it ended. They
/// are not part of the next one.
#[test]
fn records_of_an_earlier_transaction_stay_out_of_the_next() {
    let (mut log, mut ledger, first) = begun();
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    log.stage(first, 0, &mut [&mut ledger]);
    log.stage(first, 1, &mut [&mut ledger]);
    assert_eq!(log.end(&mut ledger, first, true), error::NONE);
    // Between transactions, and within the next.
    log.stage(first, 1, &mut [&mut ledger]);
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    log.stage(first, 0, &mut [&mut ledger]);
    log.stage(first, 2, &mut [&mut ledger]);
    log.decide(
        ledger.producers["tx"].next_number(),
        wall(),
        What::End {
            commit: true,
            epoch: 0,
        },
        &mut [&mut ledger],
    );
    let ended = ledger.work().unwrap();
    let span = ended.transaction.spans["t"][&0];
    assert_eq!((span.first, span.end), (2, 3));
}

/// A Kafka broker refuses what comes behind a missing record, so no producer
/// takes such a transaction for whole.
#[test]
fn a_transaction_that_lacks_a_record_is_not_committed() {
    // Its first one, or one in between.
    for sequences in [&[1, 2][..], &[0, 2]] {
        let (mut log, mut ledger, first) = begun();
        assert_eq!(log.open(&mut ledger, first, None), error::NONE);
        for sequence in sequences {
            log.stage(first, *sequence, &mut [&mut ledger]);
        }
        let refused = log.end(&mut ledger, first, true);
        assert_eq!(refused, error::INVALID_TXN_STATE, "{sequences:?}");
        assert_eq!(log.end(&mut ledger, first, false), error::NONE);
        // The next one is whole again, for a gateway that takes over too.
        assert_eq!(log.open(&mut ledger, first, None), error::NONE);
        log.stage(first, 3, &mut [&mut ledger]);
        assert_eq!(log.end(&mut log.loaded(), first, true), error::NONE);
    }
}

#[test]
fn a_new_producer_aborts_the_open_transaction_first() {
    let (mut log, mut ledger, first) = begun();
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    let second = log.init(&mut ledger, None, 8);
    assert_eq!(second, Ok(by(7, 2)), "one epoch for the abort");
    // The producer itself does the same.
    let second = second.unwrap();
    assert_eq!(log.open(&mut ledger, second, None), error::NONE);
    let third = log.init(&mut ledger, Some(second), 8);
    assert_eq!(third, Ok(by(7, 4)));
}

/// Two gateways take themselves for the coordinator. What comes first in the
/// partition counts, for both.
#[test]
fn of_two_decisions_at_once_the_first_counts() {
    let (mut log, mut ledger, first) = begun();
    let mut other = log.loaded();
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    let (id, parts) = log.records.last().unwrap().clone();
    let offset = log.records.len() as u64 - 1;
    let parts = &parts;
    other.follow(Instant::now(), &Record { offset, id, parts });
    // One commits. The other aborts, for it thinks the time is up.
    let mut told = Vec::new();
    for (ledger, commit) in [(&mut ledger, true), (&mut other, false)] {
        let asked = ledger.ask("tx", |state| end(state, first, commit));
        let Ok(Asked::Later(told_of, Some(_))) = asked else {
            panic!("not decided: {asked:?}");
        };
        told.push(told_of);
    }
    for writer in 0..2 {
        let writes = [&mut ledger, &mut other][writer].take_writes();
        for write in writes {
            log.append(write.message, write.parts, &mut [&mut ledger, &mut other]);
        }
    }
    for (ledger, told) in [&mut ledger, &mut other].into_iter().zip(&mut told) {
        assert!(told.try_recv().is_ok(), "it looks again");
        assert!(ledger.work().unwrap().commit, "the commit came first");
    }
}

#[test]
fn a_transaction_that_takes_too_long_is_aborted() {
    let (mut log, mut ledger, first) = begun();
    let since = wall() - 100_000;
    log.decide(2, since, What::Open { group: None }, &mut [&mut ledger]);
    ledger.sweep(since + 59_999);
    assert_eq!(ledger.take_writes().len(), 0, "not yet");
    ledger.sweep(since + 60_000);
    assert_eq!(log.flush(&mut ledger), 1);
    let ended = ledger.work().unwrap();
    assert_eq!((ended.commit, ended.epoch), (false, 1));
    // Its producer is fenced from then on.
    let late = log.open(&mut ledger, first, None);
    assert_eq!(late, error::PRODUCER_FENCED);
    ledger.sweep(since + 60_000);
    assert_eq!(ledger.take_writes().len(), 0, "once");
    ledger.over(&ended, false);
    log.flush(&mut ledger);
    assert_eq!(log.init(&mut ledger, None, 8), Ok(by(7, 2)));
}

#[test]
fn a_transaction_ends_before_retention_reaches_its_first_record() {
    let (mut log, mut ledger, first) = begun();
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    let mut records = 0;
    let ended = loop {
        ledger.sweep(wall());
        log.flush(&mut ledger);
        if let Some(ended) = ledger.work() {
            break ended;
        }
        for _ in 0..100 {
            let parts = vec![Bytes::from_static(&[1; 256])];
            log.append(MessageId::new(), parts, &mut [&mut ledger]);
        }
        records += 100;
    };
    assert!(!ended.commit);
    let half = LIMITS.retention_bytes / 2;
    let bytes = records * (256 + OVERHEAD);
    assert!((half..half + 200 * 512).contains(&bytes), "after {bytes}");
}

/// A gateway that takes over a transaction that ended carries on with it.
#[test]
fn a_gateway_that_takes_over_finishes_what_ended() {
    let (mut log, mut ledger, first) = begun();
    assert_eq!(log.open(&mut ledger, first, Some("g")), error::NONE);
    log.stage(first, 0, &mut [&mut ledger]);
    let _ = ledger.ask("tx", |state| end(state, first, true));
    log.flush(&mut ledger);
    let mut next = log.loaded();
    let ended = next.work().unwrap();
    assert!(ended.commit && ended.tries > 0);
    assert_eq!(ended.transaction.spans["t"].len(), 1);
    // It could not, and tries again.
    next.again(ended);
    let ended = next.work().unwrap();
    // Its records were gone in the end.
    next.over(&ended, false);
    log.flush(&mut next);
    assert!(next.work().is_none());
    let told = log.end(&mut next, first, true);
    assert_eq!(told, error::INVALID_TXN_STATE, "it was not committed");
}

/// Only the last transaction of an ID can be unfinished, however many of them
/// the partition still has.
#[test]
fn a_gateway_that_takes_over_brings_a_transaction_over_once() {
    let (mut log, mut ledger, first) = begun();
    for sequence in 0..3 {
        assert_eq!(log.open(&mut ledger, first, None), error::NONE);
        log.stage(first, sequence, &mut [&mut ledger]);
        if sequence < 2 {
            assert_eq!(log.end(&mut ledger, first, true), error::NONE);
        }
    }
    let _ = ledger.ask("tx", |state| end(state, first, true));
    log.flush(&mut ledger);
    let mut next = log.loaded();
    let span = next.work().unwrap().transaction.spans["t"][&0];
    assert_eq!((span.first, span.end), (2, 3));
    assert!(next.work().is_none(), "one task brings it over");
}

#[test]
fn the_end_of_a_transaction_is_written_until_it_is_stored() {
    let (mut log, mut ledger, first) = begun();
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    let _ = ledger.ask("tx", |state| end(state, first, true));
    log.flush(&mut ledger);
    let ended = ledger.work().unwrap();
    ledger.over(&ended, true);
    let lost = ledger.take_writes();
    assert_eq!(lost.len(), 1);
    ledger.sweep(wall());
    assert_eq!(ledger.take_writes().len(), 0, "one is on its way");
    ledger.written(Instant::now(), lost[0].id, None);
    ledger.sweep(wall());
    assert_eq!(log.flush(&mut ledger), 1);
    ledger.sweep(wall());
    assert_eq!(ledger.take_writes().len(), 0, "stored");
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
}

/// "tx" with a transaction of one record that is over, which the ledger has yet
/// to store.
fn concluded() -> (Log, Ledger, By) {
    let (mut log, mut ledger, first) = begun();
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    log.stage(first, 0, &mut [&mut ledger]);
    let _ = ledger.ask("tx", |state| end(state, first, true));
    log.flush(&mut ledger);
    let ended = ledger.work().unwrap();
    ledger.over(&ended, true);
    (log, ledger, first)
}

/// What `ledger` has to write, by the kinds and numbers of its decisions.
fn writes(ledger: &mut Ledger) -> (Vec<Outgoing>, Vec<(u64, What)>) {
    let writes = ledger.take_writes();
    let said = writes.iter().map(|write| match record::read(&write.parts) {
        Ok(Some(Said::Decision("tx", decision))) => (decision.number, decision.what),
        other => panic!("{other:?}"),
    });
    let said = said.collect();
    (writes, said)
}

/// Nobody waits for the record that a transaction is over.
#[test]
fn a_transaction_that_is_over_is_answered_and_followed_at_once() {
    let (mut log, mut ledger, first) = concluded();
    let told = ledger.ask("tx", |state| end(state, first, true));
    assert!(matches!(told, Ok(Asked::Answer(error::NONE))), "{told:?}");
    let other = ledger.ask("tx", |state| end(state, first, false));
    let refused = matches!(other, Ok(Asked::Answer(error::INVALID_TXN_STATE)));
    assert!(refused, "{other:?}");
    // The next one begins behind that record.
    let asked = ledger.ask("tx", |state| open(state, first, None));
    assert!(matches!(asked, Ok(Asked::Later(_, Some(_)))), "{asked:?}");
    let (sent, said) = writes(&mut ledger);
    let over = Idle {
        committed: Some(true),
        ..Idle::new(7, 60_000)
    };
    let begins = What::Open { group: None };
    assert_eq!(said, [(4, What::Idle(over)), (5, begins)]);
    for write in sent {
        log.append(write.message, write.parts, &mut [&mut ledger]);
    }
    let asked = ledger.ask("tx", |state| open(state, first, None));
    assert!(matches!(asked, Ok(Asked::Answer(error::NONE))), "{asked:?}");
    assert!(ledger.waiting.is_empty());
    // A new producer may come as early.
    let (mut log, mut ledger, _) = concluded();
    assert_eq!(log.init(&mut ledger, None, 8), Ok(by(7, 1)));
}

/// The record that a transaction is over may get lost, and the one behind it
/// not. Nothing follows from that one then.
#[test]
fn what_follows_a_transaction_waits_until_it_is_stored_as_over() {
    let (mut log, mut ledger, first) = concluded();
    let _ = ledger.ask("tx", |state| open(state, first, None));
    let (mut sent, _) = writes(&mut ledger);
    let (begins, over) = (sent.pop().unwrap(), sent.pop().unwrap());
    ledger.written(Instant::now(), over.id, None);
    log.append(begins.message, begins.parts, &mut [&mut ledger]);
    let known = &ledger.producers["tx"];
    assert!(known.closing(0).is_some(), "it did not begin");
    // Both are written again.
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    log.stage(first, 1, &mut [&mut ledger]);
    // To whoever reads all of it, too.
    let mut next = log.loaded();
    for ledger in [&mut ledger, &mut next] {
        let asked = ledger.ask("tx", |state| open(state, first, None));
        assert!(matches!(asked, Ok(Asked::Answer(error::NONE))), "{asked:?}");
    }
}

#[test]
fn a_small_transaction_is_at_hand_when_it_ends() {
    let (mut log, mut ledger, first) = begun();
    let held = |ledger: &mut Ledger| {
        let held = ledger.work().unwrap().held;
        held.map(|held| held.records().len())
    };
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    log.stage(first, 0, &mut [&mut ledger]);
    log.stage(by(6, 0), 1, &mut [&mut ledger]);
    // One that began before this gateway took over is not.
    let mut next = log.loaded();
    for ledger in [&mut ledger, &mut next] {
        log.stage(first, 1, &mut [ledger]);
        let _ = ledger.ask("tx", |state| end(state, first, true));
        log.flush(ledger);
    }
    assert_eq!((held(&mut ledger), held(&mut next)), (Some(2), None));
    assert_eq!(ledger.room.free(), 1 << 20, "its room is free again");
}

#[test]
fn a_transaction_without_room_is_read_again() {
    let (mut log, mut ledger, first) = begun();
    ledger.room = Room::new(500);
    assert_eq!(log.open(&mut ledger, first, None), error::NONE);
    log.stage(first, 0, &mut [&mut ledger]);
    assert!(ledger.room.free() < 500);
    log.stage(first, 1, &mut [&mut ledger]);
    assert_eq!(ledger.room.free(), 500);
    let _ = ledger.ask("tx", |state| end(state, first, true));
    log.flush(&mut ledger);
    let ended = ledger.work().unwrap();
    assert!(ended.held.is_none(), "a part of it is of no use");
    let span = ended.transaction.spans["t"][&0];
    assert_eq!((span.first, span.end), (0, 2));
}

#[test]
fn an_idle_id_is_repeated_while_it_counts_and_then_dropped() {
    let (mut log, mut ledger, first) = begun();
    let since = ledger.producers["tx"].due(i64::MAX, 0, &LIMITS.bounds());
    assert!(matches!(since.unwrap().what, What::Forget));
    let now = wall();
    ledger.sweep(now);
    assert_eq!(ledger.take_writes().len(), 0, "fresh");
    let parts = vec![Bytes::from(vec![1; 300 << 10])];
    log.append(MessageId::new(), parts, &mut [&mut ledger]);
    ledger.sweep(now);
    assert_eq!(log.flush(&mut ledger), 1, "said again");
    ledger.sweep(now);
    assert_eq!(ledger.take_writes().len(), 0, "once");
    // What repeats it is enough to know the ID.
    let (id, parts) = log.records.last().unwrap();
    let (offset, id) = (9, *id);
    let mut next = self::ledger();
    next.load(Instant::now(), &Record { offset, id, parts });
    assert_eq!(log.open(&mut next, first, None), error::NONE);
    log.records.pop();
    ledger.sweep(now + 1_001_000);
    log.flush(&mut ledger);
    let gone = log.open(&mut ledger, first, None);
    assert_eq!(gone, error::INVALID_PRODUCER_ID_MAPPING);
    assert_eq!(log.init(&mut ledger, None, 8), Ok(by(8, 0)));
}

#[test]
fn a_partition_takes_no_more_ids_than_it_may() {
    let mut ledger = ledger();
    let idle = |number| Idle::new(number, 60_000);
    for number in 0..3 {
        let decision = Decision {
            number: 1,
            time: wall(),
            what: What::Idle(idle(number)),
        };
        let parts = [record::decision(&format!("tx-{number}"), &decision)];
        let read = Record {
            offset: 0,
            id: MessageId::new(),
            parts: &parts,
        };
        ledger.load(Instant::now(), &read);
    }
    let asked = ledger.ask("more", |_| Step::<()>::Decide(What::Idle(idle(9))));
    assert_eq!(asked.err(), Some(error::COORDINATOR_NOT_AVAILABLE));
    assert!(ledger.ask("tx-1", |_| Step::<()>::Wait).is_ok());
    assert_eq!(sentinel::NO_PRODUCER_EPOCH, idle(1).before);
}
