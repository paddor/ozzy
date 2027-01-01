//! What a coordinator keeps in its groups-topic partition: the live record
//! of each key, the records still to write, and when a live record must be
//! written again before retention deletes it.
//!
//! Writes of one key go out one at a time, in the order they were made, so
//! the partition holds them in that order: a write that failed may still
//! land, and a later one must land after it. A write is applied once it is
//! confirmed, and a commit is answered once all its writes are applied.
//!
//! Retention deletes whole segments by their capacity. The store counts
//! the bytes written to the partition after each live record, with a
//! margin per record, and writes a record again once a quarter of the
//! retention bytes came after it. A repeated record names the offset of the
//! first, and never replaces a later one.
//!
//! Offsets of a transaction wait as pending ones for its mark, a later record
//! that another gateway may write. It settles those before it: they become the
//! group's offsets as of the mark, or are gone. Nothing is written for that. A
//! coordinator that reads the partition comes to the same, and what is live
//! afterwards is written again in its time.

mod entries;

use crate::api::error;
use crate::groups::record::{self, Committed, Key, MarkKey, OffsetKey, Value};
use crate::writing::Outgoing;
use bytes::Bytes;
use entries::{Entries, Entry, Live};
use ozzy::MessageId;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use tokio::sync::oneshot;

/// Bytes counted for a record beyond its parts: framing, descriptors, and
/// index rows.
pub const OVERHEAD: u64 = 256;

/// What became of a write that the coordinator must act on.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Done {
    /// A group's image of `generation` was stored, or not.
    Image(String, i32, bool),
    /// A group's record was deleted.
    Deleted(String),
}

/// Why a record is written, which decides what its outcome leads to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Purpose {
    /// A group's image of this generation.
    Image(i32),
    /// One offset of a commit, whose code is in `slot` of the answer.
    Commit {
        request: u64,
        slot: usize,
    },
    /// The live record of this version again.
    Rewrite(u64),
    Delete,
    /// An asked deletion: answered as a commit is.
    Erase {
        request: u64,
        slot: usize,
    },
}

/// A record to write, or on its way.
#[derive(Debug)]
struct Write {
    /// Its key's entry: kept while the write is pending.
    entry: usize,
    /// `None` deletes the key.
    value: Option<Value>,
    purpose: Purpose,
    /// As in [`Live`], and zero until it is sent.
    at: u64,
    bytes: u64,
}

/// A commit or an asked deletion that waits for its writes.
#[derive(Debug)]
struct Commit {
    /// One per partition asked for, in request order.
    codes: Vec<i16>,
    /// Writes without an outcome.
    waiting: usize,
    reply: oneshot::Sender<Vec<i16>>,
}

/// The answer to an `OffsetCommit`: one code per partition, in request
/// order, now or once every offset is stored and applied.
pub type Committing = super::Answer<Vec<i16>>;

/// A coordinator's records.
#[derive(Debug, Default)]
pub(super) struct Store {
    /// Every key with a live record or a pending write.
    entries: Entries,
    /// The entries of live keys without a write pending, by their place.
    by_age: BTreeMap<u64, usize>,
    /// Bytes counted for the live records alone.
    live_bytes: u64,
    /// Bytes counted for every record written to the partition.
    written: u64,
    /// Writes not sent yet, in the order they were made.
    queue: VecDeque<Write>,
    /// Writes sent and without an outcome, by their [`Outgoing::id`].
    sent: BTreeMap<u64, Write>,
    /// The next number for a write or a commit.
    next: u64,
    /// By the number that their writes have as `request`.
    commits: BTreeMap<u64, Commit>,
}

impl Store {
    /// Take a record read from the partition at `offset`, `bytes` long. `false`
    /// if a later one of its key came before it.
    pub(super) fn load(&mut self, said: record::Said, offset: u64, bytes: u64) -> bool {
        let at = self.written;
        self.skip(bytes);
        let Some(value) = said.value else {
            let entry = self.entries.of(&said.key);
            return entry.is_some_and(|entry| self.unplace(entry, offset).is_some());
        };
        let entry = self.entries.entry(said.key);
        let live = Live {
            value,
            version: said.repeats.unwrap_or(offset),
            at,
            bytes: bytes + OVERHEAD,
        };
        self.place(entry, live)
    }

    /// Count a record of `bytes` read from the partition that is not the
    /// gateway's.
    pub(super) fn skip(&mut self, bytes: u64) {
        self.written += bytes + OVERHEAD;
    }

    /// Make `live` the live record of `entry`, unless that is from a later one:
    /// `false` then. A transaction's offsets that have their mark are settled.
    fn place(&mut self, entry: usize, live: Live) -> bool {
        let placed = self.put(entry, live);
        if placed {
            self.conclude(entry);
        }
        placed
    }

    fn put(&mut self, entry: usize, live: Live) -> bool {
        let Some(kept) = self.entries.get_mut(entry) else {
            return false;
        };
        if kept.live.as_ref().is_some_and(|old| old.outlives(&live)) {
            return false;
        }
        self.live_bytes += live.bytes;
        let at = live.at;
        if let Some(old) = kept.live.replace(live) {
            self.live_bytes -= old.bytes;
            self.by_age.remove(&old.at);
        }
        if kept.pending == 0 {
            self.by_age.insert(at, entry);
        }
        true
    }

    /// Take the live record of `entry`, unless it is from after `offset`.
    fn unplace(&mut self, entry: usize, offset: u64) -> Option<Live> {
        let kept = self.entries.get_mut(entry)?;
        let live = kept.live.take_if(|live| live.version <= offset);
        if let Some(live) = &live {
            self.live_bytes -= live.bytes;
            self.by_age.remove(&live.at);
        }
        if kept.live.is_none() && kept.pending == 0 {
            self.entries.forget(entry);
        }
        live
    }

    /// Settle the pending offsets that the mark in `entry` decides, or the one
    /// in `entry` if its mark came before it was known.
    fn conclude(&mut self, entry: usize) {
        let (key, pending) = match self.entries.key(entry) {
            Some(Key::Mark(key)) => (key.clone(), self.entries.pending(key)),
            Some(Key::Pending(key)) => {
                let (group, producer) = (key.group.clone(), key.producer);
                (MarkKey { group, producer }, vec![entry])
            }
            _ => return,
        };
        let live = self.entries.live(&Key::Mark(key));
        let Some(Live {
            value: Value::Mark(mark),
            version,
            ..
        }) = live
        else {
            return;
        };
        let (mark, version) = (*mark, *version);
        for entry in pending {
            let Some(Entry {
                key: Key::Pending(key),
                live:
                    Some(Live {
                        value: Value::Pending(pending),
                        ..
                    }),
                ..
            }) = self.entries.get(entry)
            else {
                continue;
            };
            let key = key.clone();
            let until = match pending.epoch.cmp(&mark.epoch) {
                // Its producer is fenced, so it is gone, however late it came.
                Ordering::Less => u64::MAX,
                Ordering::Equal => version,
                Ordering::Greater => continue,
            };
            let Some(live) = self.unplace(entry, until) else {
                continue;
            };
            if let Value::Pending(pending) = live.value
                && pending.epoch == mark.epoch
                && mark.committed
            {
                let entry = self.entries.entry(Key::Offset(OffsetKey {
                    group: key.group,
                    topic: key.topic,
                    partition: key.partition,
                }));
                let value = Value::Offset(pending.offset);
                self.put(
                    entry,
                    Live {
                        value,
                        version,
                        ..live
                    },
                );
            }
        }
    }

    /// Queue a write of `entry`'s key.
    fn write(&mut self, entry: usize, value: Option<Value>, purpose: Purpose) {
        let Some(kept) = self.entries.get_mut(entry) else {
            return;
        };
        kept.pending += 1;
        if let Some(live) = &kept.live {
            self.by_age.remove(&live.at);
        }
        self.queue.push_back(Write {
            entry,
            value,
            purpose,
            at: 0,
            bytes: 0,
        });
    }

    /// Store a group's image.
    pub(super) fn image(&mut self, image: super::Image) {
        let generation = image.generation;
        let entry = self.entries.entry(Key::Group(image.group.clone()));
        self.write(entry, Some(Value::Group(image)), Purpose::Image(generation));
    }

    /// Store `offsets`, each with its slot in `codes`, whose other codes are
    /// already decided. `most` bounds the live bytes: a key that is not
    /// live yet gets error -1 beyond it.
    pub(super) fn commit(
        &mut self,
        offsets: Vec<(usize, Key, Value)>,
        mut codes: Vec<i16>,
        most: u64,
    ) -> Committing {
        let request = self.next;
        self.next += 1;
        let mut waiting = 0;
        for (slot, key, value) in offsets {
            let live = || self.entries.live(&key).is_some();
            if self.live_bytes > most && !live() {
                codes[slot] = error::UNKNOWN_SERVER_ERROR;
                continue;
            }
            let entry = self.entries.entry(key);
            self.write(entry, Some(value), Purpose::Commit { request, slot });
            waiting += 1;
        }
        self.hold(request, codes, waiting)
    }

    /// Delete `keys`, each with its slot in `codes`, whose other codes are
    /// already decided: answered once every deletion is confirmed. A key
    /// neither live nor pending is deleted already.
    pub(super) fn erase(&mut self, keys: Vec<(usize, Key)>, codes: Vec<i16>) -> Committing {
        let request = self.next;
        self.next += 1;
        let mut waiting = 0;
        for (slot, key) in keys {
            if let Some(entry) = self.entries.of(&key) {
                self.write(entry, None, Purpose::Erase { request, slot });
                waiting += 1;
            }
        }
        self.hold(request, codes, waiting)
    }

    /// Answer `codes` once `waiting` writes of `request` are answered.
    fn hold(&mut self, request: u64, codes: Vec<i16>, waiting: usize) -> Committing {
        if waiting == 0 {
            return Committing::Now(codes);
        }
        let (reply, answer) = oneshot::channel();
        let commit = Commit {
            codes,
            waiting,
            reply,
        };
        self.commits.insert(request, commit);
        Committing::Held(answer)
    }

    /// Delete `key` unless a write of it is pending.
    pub(super) fn delete(&mut self, key: &Key) {
        let idle = |kept: &Entry| kept.live.is_some() && kept.pending == 0;
        if let Some(entry) = self.entries.of(key)
            && self.entries.get(entry).is_some_and(idle)
        {
            self.write(entry, None, Purpose::Delete);
        }
    }

    /// The records to send now, in order: each key's oldest unsent write
    /// whose previous write was answered. Live records that a quarter of
    /// `retention` bytes came after are written again first.
    pub(super) fn take(&mut self, retention: u64, most: usize) -> Vec<Outgoing> {
        let threshold = retention / 4;
        while let Some((&at, _)) = self.by_age.first_key_value()
            && at.saturating_add(threshold) < self.written
            && let Some((_, entry)) = self.by_age.pop_first()
        {
            let live = self.entries.get(entry).and_then(|kept| kept.live.as_ref());
            if let Some(live) = live {
                let (value, purpose) = (live.value.clone(), Purpose::Rewrite(live.version));
                self.write(entry, Some(value), purpose);
            }
        }
        let mut out = Vec::new();
        let mut kept = VecDeque::new();
        while let Some(mut write) = self.queue.pop_front() {
            let Some(entry) = self.entries.get_mut(write.entry) else {
                continue;
            };
            // The first write of a key that is not busy goes; it makes the
            // key busy, so the writes behind it stay, in order.
            if entry.busy {
                kept.push_back(write);
                continue;
            }
            entry.busy = true;
            let mut parts = record::encode(&entry.key, write.value.as_ref(), most);
            if let Purpose::Rewrite(version) = write.purpose {
                parts.push(record::repeated(version));
            }
            let length: usize = parts.iter().map(Bytes::len).sum();
            write.bytes = length as u64 + OVERHEAD;
            write.at = self.written;
            self.written += write.bytes;
            let id = self.next;
            self.next += 1;
            self.sent.insert(id, write);
            let message = MessageId::new();
            out.push(Outgoing { id, message, parts });
        }
        self.queue = kept;
        out
    }

    /// Write `id` was confirmed at `offset`, or not: apply it, answer its commit,
    /// and say what the coordinator must act on.
    pub(super) fn written(&mut self, id: u64, offset: Option<u64>) -> Option<Done> {
        let Write {
            entry,
            value,
            purpose,
            at,
            bytes,
        } = self.sent.remove(&id)?;
        match (offset, value) {
            (Some(offset), Some(value)) => {
                let version = match purpose {
                    Purpose::Rewrite(version) => version,
                    _ => offset,
                };
                let live = Live {
                    value,
                    version,
                    at,
                    bytes,
                };
                self.place(entry, live);
            }
            (Some(offset), None) => drop(self.unplace(entry, offset)),
            (None, _) => {}
        }
        // The entry is kept until the write settles.
        let ok = offset.is_some();
        let group = |store: &Self| store.entries.key(entry).map(|key| key.group().to_owned());
        let done = match purpose {
            Purpose::Image(generation) => {
                group(self).map(|group| Done::Image(group, generation, ok))
            }
            Purpose::Commit { request, slot } => {
                self.committed(request, slot, ok);
                // It may still land, and must not wait there for the mark of a
                // later transaction. A later write takes its place anyway.
                let last = |kept: &Entry| kept.pending == 1 && matches!(kept.key, Key::Pending(_));
                if !ok && self.entries.get(entry).is_some_and(last) {
                    self.write(entry, None, Purpose::Delete);
                }
                None
            }
            Purpose::Erase { request, slot } => {
                self.committed(request, slot, ok);
                group(self).map(Done::Deleted)
            }
            Purpose::Delete => match self.entries.key(entry) {
                Some(Key::Group(group)) if ok => Some(Done::Deleted(group.clone())),
                _ => None,
            },
            Purpose::Rewrite(_) => None,
        };
        self.settle(entry);
        done
    }

    /// One write of commit `request` was answered.
    fn committed(&mut self, request: u64, slot: usize, ok: bool) {
        let Some(commit) = self.commits.get_mut(&request) else {
            return;
        };
        if !ok {
            commit.codes[slot] = error::COORDINATOR_NOT_AVAILABLE;
        }
        commit.waiting -= 1;
        if commit.waiting == 0
            && let Some(commit) = self.commits.remove(&request)
        {
            let _ = commit.reply.send(commit.codes);
        }
    }

    /// One write of `key` was answered: the key is no longer busy, and once
    /// no write is pending, its live record takes its place by age again.
    fn settle(&mut self, entry: usize) {
        let Some(kept) = self.entries.get_mut(entry) else {
            return;
        };
        kept.busy = false;
        kept.pending = kept.pending.saturating_sub(1);
        if kept.pending > 0 {
            return;
        }
        match &kept.live {
            Some(live) => {
                self.by_age.insert(live.at, entry);
            }
            None => self.entries.forget(entry),
        }
    }

    /// The committed offset of `key`, once stored.
    pub(super) fn offset(&self, key: &Key) -> Option<&Committed> {
        match self.entries.live(key).map(|live| &live.value) {
            Some(Value::Offset(committed)) => Some(committed),
            _ => None,
        }
    }

    /// The epoch below which transactions of `producer` are over for `group`, if
    /// one had its mark.
    pub(super) fn fence(&self, group: &str, producer: i64) -> Option<i16> {
        let group = group.to_owned();
        let mark = self.entries.live(&Key::Mark(MarkKey { group, producer }));
        match mark?.value {
            Value::Mark(mark) => Some(mark.epoch),
            _ => None,
        }
    }

    /// What is live of `group` besides its image: its offsets, by topic and
    /// partition, then those that wait for a mark, then the marks.
    pub(super) fn facts(&self, group: &str) -> impl Iterator<Item = (&Key, &Value)> {
        let live = self.entries.of_group(group).filter_map(|entry| {
            let kept = self.entries.get(entry)?;
            Some((&kept.key, &kept.live.as_ref()?.value))
        });
        live.filter(|(key, _)| !matches!(key, Key::Group(_)))
    }

    /// Every stored offset of `group`, by topic and partition.
    pub(super) fn offsets(&self, group: &str) -> impl Iterator<Item = (&OffsetKey, &Committed)> {
        self.facts(group).filter_map(|fact| match fact {
            (Key::Offset(key), Value::Offset(committed)) => Some((key, committed)),
            _ => None,
        })
    }

    /// Whether `group` has a live record or a pending write.
    pub(super) fn holds(&self, group: &str) -> bool {
        self.entries.of_group(group).next().is_some()
    }

    /// Every key of `group` with a live record or a pending write.
    pub(super) fn keys(&self, group: &str) -> BTreeSet<Key> {
        let keys = self.entries.of_group(group);
        keys.filter_map(|entry| self.entries.key(entry).cloned())
            .collect()
    }
}

#[cfg(test)]
mod tests;
