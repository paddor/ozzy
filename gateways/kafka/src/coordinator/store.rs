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
//! retention bytes came after it.

use crate::api::error;
use crate::groups::record::{self, Committed, Key, OffsetKey, Value};
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use tokio::sync::oneshot;

/// Bytes counted for a record beyond its parts: framing, descriptors, and
/// index rows.
pub const OVERHEAD: u64 = 256;

/// One record to send to the coordinator's partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outgoing {
    /// What [`super::Coordinator::written`] is told.
    pub id: u64,
    /// The record's parts.
    pub parts: Vec<Bytes>,
}

/// What became of a write that the coordinator must act on.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Done {
    /// A group's image of `generation` was stored, or not.
    Image(String, i32, bool),
    /// A group's record was deleted.
    Deleted(String),
}

/// A live record.
#[derive(Debug)]
struct Live {
    value: Value,
    /// Bytes written to the partition before it: no two live records have
    /// the same place.
    at: u64,
    /// Its bytes, as counted.
    bytes: u64,
}

/// What the store keeps of one key: kept while the key has a live record
/// or a pending write.
#[derive(Debug, Default)]
struct Entry {
    live: Option<Live>,
    /// Writes queued or sent.
    pending: usize,
    /// Whether one of them is sent and not answered.
    busy: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Purpose {
    Image(i32),
    Commit {
        request: u64,
        slot: usize,
    },
    Rewrite,
    Delete,
    /// An asked deletion: answered as a commit is.
    Erase {
        request: u64,
        slot: usize,
    },
}

#[derive(Debug)]
struct Write {
    key: Key,
    value: Option<Value>,
    purpose: Purpose,
    at: u64,
    bytes: u64,
}

/// A commit waiting for its writes.
#[derive(Debug)]
struct Commit {
    codes: Vec<i16>,
    waiting: usize,
    reply: oneshot::Sender<Vec<i16>>,
}

/// The answer to an `OffsetCommit`: one code per partition, in request
/// order, now or once every offset is stored and applied.
pub type Committing = super::Answer<Vec<i16>>;

/// A coordinator's records.
#[derive(Debug, Default)]
pub(super) struct Store {
    /// Every key with a live record or a pending write. One lookup serves
    /// a write's every step.
    entries: BTreeMap<Key, Entry>,
    /// Live keys without a write pending, by their place.
    by_age: BTreeMap<u64, Key>,
    live_bytes: u64,
    /// Bytes counted for every record written to the partition.
    written: u64,
    /// Writes not sent yet, in the order they were made.
    queue: VecDeque<Write>,
    sent: BTreeMap<u64, Write>,
    next: u64,
    commits: BTreeMap<u64, Commit>,
}

impl Store {
    /// Take a record read from the partition, `bytes` long.
    pub(super) fn load(&mut self, key: &Key, value: Option<Value>, bytes: u64) {
        let at = self.written;
        self.written += bytes + OVERHEAD;
        match value {
            Some(value) => self.place(key, value, at, bytes + OVERHEAD),
            None => self.unplace(key),
        }
    }

    /// Count a record of `bytes` read from the partition that is not the
    /// gateway's.
    pub(super) fn skip(&mut self, bytes: u64) {
        self.written += bytes + OVERHEAD;
    }

    /// Make `value`, placed at `at`, the live record of `key`.
    fn place(&mut self, key: &Key, value: Value, at: u64, bytes: u64) {
        if !self.entries.contains_key(key) {
            self.entries.insert(key.clone(), Entry::default());
        }
        let Some(entry) = self.entries.get_mut(key) else {
            return;
        };
        self.live_bytes += bytes;
        if let Some(old) = entry.live.replace(Live { value, at, bytes }) {
            self.live_bytes -= old.bytes;
            self.by_age.remove(&old.at);
        }
        if entry.pending == 0 {
            self.by_age.insert(at, key.clone());
        }
    }

    fn unplace(&mut self, key: &Key) {
        let Some(entry) = self.entries.get_mut(key) else {
            return;
        };
        if let Some(live) = entry.live.take() {
            self.live_bytes -= live.bytes;
            self.by_age.remove(&live.at);
        }
        if entry.pending == 0 {
            self.entries.remove(key);
        }
    }

    /// Whether `key` has a live record.
    fn is_live(&self, key: &Key) -> bool {
        self.entries
            .get(key)
            .is_some_and(|entry| entry.live.is_some())
    }

    /// Queue a write of `key`.
    fn write(&mut self, key: Key, value: Option<Value>, purpose: Purpose) {
        let entry = self.entries.entry(key.clone()).or_default();
        entry.pending += 1;
        if let Some(live) = &entry.live {
            self.by_age.remove(&live.at);
        }
        self.queue.push_back(Write {
            key,
            value,
            purpose,
            at: 0,
            bytes: 0,
        });
    }

    /// Store a group's image.
    pub(super) fn image(&mut self, image: super::Image) {
        let generation = image.generation;
        let key = Key::Group(image.group.clone());
        self.write(key, Some(Value::Group(image)), Purpose::Image(generation));
    }

    /// Store `offsets`, each with its slot in `codes`, whose other codes are
    /// already decided. `most` bounds the live bytes: a key that is not
    /// live yet gets error -1 beyond it.
    pub(super) fn commit(
        &mut self,
        offsets: Vec<(usize, OffsetKey, Committed)>,
        mut codes: Vec<i16>,
        most: u64,
    ) -> Committing {
        let request = self.next;
        self.next += 1;
        let mut waiting = 0;
        for (slot, key, committed) in offsets {
            let key = Key::Offset(key);
            if self.live_bytes > most && !self.is_live(&key) {
                codes[slot] = error::UNKNOWN_SERVER_ERROR;
                continue;
            }
            self.write(
                key,
                Some(Value::Offset(committed)),
                Purpose::Commit { request, slot },
            );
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
            if self.entries.contains_key(&key) {
                self.write(key, None, Purpose::Erase { request, slot });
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
        let idle = |entry: &Entry| entry.live.is_some() && entry.pending == 0;
        if self.entries.get(key).is_some_and(idle) {
            self.write(key.clone(), None, Purpose::Delete);
        }
    }

    /// The records to send now, in order: each key's oldest unsent write
    /// whose previous write was answered. Live records that a quarter of
    /// `retention` bytes came after are written again first.
    pub(super) fn take(&mut self, retention: u64, most: usize) -> Vec<Outgoing> {
        let threshold = retention / 4;
        while let Some((&at, _)) = self.by_age.first_key_value()
            && at.saturating_add(threshold) < self.written
            && let Some((_, key)) = self.by_age.pop_first()
        {
            let live = self.entries.get(&key).and_then(|entry| entry.live.as_ref());
            let value = live.map(|live| live.value.clone());
            self.write(key, value, Purpose::Rewrite);
        }
        let mut out = Vec::new();
        let mut kept = VecDeque::new();
        while let Some(mut write) = self.queue.pop_front() {
            // The first write of a key that is not busy goes; it makes the
            // key busy, so the writes behind it stay, in order.
            if let Some(entry) = self.entries.get_mut(&write.key) {
                if entry.busy {
                    kept.push_back(write);
                    continue;
                }
                entry.busy = true;
            }
            let parts = record::encode(&write.key, write.value.as_ref(), most);
            let length: usize = parts.iter().map(Bytes::len).sum();
            write.bytes = length as u64 + OVERHEAD;
            write.at = self.written;
            self.written += write.bytes;
            let id = self.next;
            self.next += 1;
            self.sent.insert(id, write);
            out.push(Outgoing { id, parts });
        }
        self.queue = kept;
        out
    }

    /// Whether write `id` was confirmed: apply it, answer its commit, and
    /// say what the coordinator must act on.
    pub(super) fn written(&mut self, id: u64, ok: bool) -> Option<Done> {
        let write = self.sent.remove(&id)?;
        let Write {
            key,
            value,
            purpose,
            at,
            bytes,
        } = write;
        let done = match (purpose, value) {
            (Purpose::Delete, _) if ok => {
                self.unplace(&key);
                match &key {
                    Key::Group(group) => Some(Done::Deleted(group.clone())),
                    Key::Offset(_) => None,
                }
            }
            (Purpose::Image(generation), value) => {
                if ok && let Some(value) = value {
                    self.place(&key, value, at, bytes);
                }
                Some(Done::Image(key.group().to_owned(), generation, ok))
            }
            (Purpose::Commit { request, slot }, value) => {
                if ok && let Some(value) = value {
                    self.place(&key, value, at, bytes);
                }
                self.committed(request, slot, ok);
                None
            }
            (Purpose::Erase { request, slot }, _) => {
                if ok {
                    self.unplace(&key);
                }
                self.committed(request, slot, ok);
                Some(Done::Deleted(key.group().to_owned()))
            }
            (Purpose::Rewrite, Some(value)) if ok => {
                self.place(&key, value, at, bytes);
                None
            }
            _ => None,
        };
        self.settle(key);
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
    fn settle(&mut self, key: Key) {
        let Some(entry) = self.entries.get_mut(&key) else {
            return;
        };
        entry.busy = false;
        entry.pending = entry.pending.saturating_sub(1);
        if entry.pending > 0 {
            return;
        }
        match &entry.live {
            Some(live) => {
                self.by_age.insert(live.at, key);
            }
            None => {
                self.entries.remove(&key);
            }
        }
    }

    /// The committed offset of `key`, once stored.
    pub(super) fn offset(&self, key: &Key) -> Option<&Committed> {
        let live = self.entries.get(key).and_then(|entry| entry.live.as_ref());
        match live.map(|live| &live.value) {
            Some(Value::Offset(committed)) => Some(committed),
            _ => None,
        }
    }

    /// Every stored offset of `group`, by topic and partition.
    pub(super) fn offsets<'a>(
        &'a self,
        group: &str,
    ) -> impl Iterator<Item = (&'a OffsetKey, &'a Committed)> + 'a {
        let start = Key::Offset(OffsetKey {
            group: group.to_owned(),
            topic: String::new(),
            partition: i32::MIN,
        });
        let group = group.to_owned();
        let offsets = (self.entries.range(start..)).map_while(move |(key, entry)| match key {
            Key::Offset(key) if key.group == group => Some((key, entry)),
            _ => None,
        });
        offsets.filter_map(
            |(key, entry)| match entry.live.as_ref().map(|live| &live.value) {
                Some(Value::Offset(committed)) => Some((key, committed)),
                _ => None,
            },
        )
    }

    /// Whether `group` has a live record or a pending write.
    pub(super) fn holds(&self, group: &str) -> bool {
        of(&self.entries, group).next().is_some()
    }

    /// Every key of `group` with a live record or a pending write.
    pub(super) fn keys(&self, group: &str) -> BTreeSet<Key> {
        of(&self.entries, group).cloned().collect()
    }
}

/// The keys of `group` in `map`.
fn of<'a, V>(map: &'a BTreeMap<Key, V>, group: &'a str) -> impl Iterator<Item = &'a Key> {
    let first = Key::Offset(OffsetKey {
        group: group.to_owned(),
        topic: String::new(),
        partition: i32::MIN,
    });
    let image = map.get_key_value(&Key::Group(group.to_owned()));
    let offsets =
        (map.range(first..).map(|(key, _)| key)).take_while(move |key| key.group() == group);
    image.map(|(key, _)| key).into_iter().chain(offsets)
}

#[cfg(test)]
mod tests;
