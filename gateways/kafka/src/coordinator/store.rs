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
use slab::Slab;
use std::collections::{BTreeMap, BTreeSet, VecDeque, btree_map};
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
#[derive(Debug)]
struct Entry {
    key: Key,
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
    /// Its key's entry: kept while the write is pending.
    entry: usize,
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
    /// The entry of every key with a live record or a pending write, in
    /// key order.
    index: BTreeMap<Key, usize>,
    /// The entries. A write carries its key's entry, so only queuing it
    /// looks its key up.
    entries: Slab<Entry>,
    /// The entries of live keys without a write pending, by their place.
    by_age: BTreeMap<u64, usize>,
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
            Some(value) => {
                let entry = self.entry(key.clone());
                self.place(entry, value, at, bytes + OVERHEAD);
            }
            None => {
                if let Some(&entry) = self.index.get(key) {
                    self.unplace(entry);
                }
            }
        }
    }

    /// Count a record of `bytes` read from the partition that is not the
    /// gateway's.
    pub(super) fn skip(&mut self, bytes: u64) {
        self.written += bytes + OVERHEAD;
    }

    /// The entry of `key`, made if it has none.
    fn entry(&mut self, key: Key) -> usize {
        match self.index.entry(key) {
            btree_map::Entry::Occupied(found) => *found.get(),
            btree_map::Entry::Vacant(free) => {
                let entry = self.entries.insert(Entry {
                    key: free.key().clone(),
                    live: None,
                    pending: 0,
                    busy: false,
                });
                *free.insert(entry)
            }
        }
    }

    /// Drop `entry`, which has no live record and no pending write.
    fn forget(&mut self, entry: usize) {
        if let Some(entry) = self.entries.try_remove(entry) {
            self.index.remove(&entry.key);
        }
    }

    /// Make `value`, placed at `at`, the live record of `entry`.
    fn place(&mut self, entry: usize, value: Value, at: u64, bytes: u64) {
        let Some(kept) = self.entries.get_mut(entry) else {
            return;
        };
        self.live_bytes += bytes;
        if let Some(old) = kept.live.replace(Live { value, at, bytes }) {
            self.live_bytes -= old.bytes;
            self.by_age.remove(&old.at);
        }
        if kept.pending == 0 {
            self.by_age.insert(at, entry);
        }
    }

    fn unplace(&mut self, entry: usize) {
        let Some(kept) = self.entries.get_mut(entry) else {
            return;
        };
        if let Some(live) = kept.live.take() {
            self.live_bytes -= live.bytes;
            self.by_age.remove(&live.at);
        }
        if kept.pending == 0 {
            self.forget(entry);
        }
    }

    /// The entry of `key`, if it has one.
    fn find(&self, key: &Key) -> Option<&Entry> {
        let entry = self.index.get(key)?;
        self.entries.get(*entry)
    }

    /// The key of `entry`.
    fn key(&self, entry: usize) -> Option<&Key> {
        self.entries.get(entry).map(|kept| &kept.key)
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
        let entry = self.entry(Key::Group(image.group.clone()));
        self.write(entry, Some(Value::Group(image)), Purpose::Image(generation));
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
            let live = || self.find(&key).is_some_and(|kept| kept.live.is_some());
            if self.live_bytes > most && !live() {
                codes[slot] = error::UNKNOWN_SERVER_ERROR;
                continue;
            }
            let entry = self.entry(key);
            self.write(
                entry,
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
            if let Some(&entry) = self.index.get(&key) {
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
        if let Some(&entry) = self.index.get(key)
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
            let value = live.map(|live| live.value.clone());
            self.write(entry, value, Purpose::Rewrite);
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
            let parts = record::encode(&entry.key, write.value.as_ref(), most);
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
            entry,
            value,
            purpose,
            at,
            bytes,
        } = write;
        // The entry is kept until the write settles.
        let group = |store: &Self| store.key(entry).map(|key| key.group().to_owned());
        let done = match (purpose, value) {
            (Purpose::Delete, _) if ok => {
                self.unplace(entry);
                match self.key(entry) {
                    Some(Key::Group(group)) => Some(Done::Deleted(group.clone())),
                    _ => None,
                }
            }
            (Purpose::Image(generation), value) => {
                if ok && let Some(value) = value {
                    self.place(entry, value, at, bytes);
                }
                group(self).map(|group| Done::Image(group, generation, ok))
            }
            (Purpose::Commit { request, slot }, value) => {
                if ok && let Some(value) = value {
                    self.place(entry, value, at, bytes);
                }
                self.committed(request, slot, ok);
                None
            }
            (Purpose::Erase { request, slot }, _) => {
                if ok {
                    self.unplace(entry);
                }
                self.committed(request, slot, ok);
                group(self).map(Done::Deleted)
            }
            (Purpose::Rewrite, Some(value)) if ok => {
                self.place(entry, value, at, bytes);
                None
            }
            _ => None,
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
            None => self.forget(entry),
        }
    }

    /// The committed offset of `key`, once stored.
    pub(super) fn offset(&self, key: &Key) -> Option<&Committed> {
        let live = self.find(key).and_then(|kept| kept.live.as_ref());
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
        let offsets = (self.index.range(start..)).map_while(move |(key, &entry)| match key {
            Key::Offset(key) if key.group == group => Some((key, entry)),
            _ => None,
        });
        offsets.filter_map(|(key, entry)| {
            let live = self.entries.get(entry)?.live.as_ref();
            match live.map(|live| &live.value) {
                Some(Value::Offset(committed)) => Some((key, committed)),
                _ => None,
            }
        })
    }

    /// Whether `group` has a live record or a pending write.
    pub(super) fn holds(&self, group: &str) -> bool {
        of(&self.index, group).next().is_some()
    }

    /// Every key of `group` with a live record or a pending write.
    pub(super) fn keys(&self, group: &str) -> BTreeSet<Key> {
        of(&self.index, group).cloned().collect()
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
