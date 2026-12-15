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
    /// Bytes written to the partition before it.
    at: u64,
    /// Its bytes, as counted.
    bytes: u64,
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
/// order, now or once the offsets are stored.
#[derive(Debug)]
pub enum Committing {
    /// Answered at once.
    Now(Vec<i16>),
    /// Answered once every offset is stored and applied.
    Held(oneshot::Receiver<Vec<i16>>),
}

/// A coordinator's records.
#[derive(Debug, Default)]
pub(super) struct Store {
    live: BTreeMap<Key, Live>,
    /// Live keys without a write pending, by their place.
    by_age: BTreeSet<(u64, Key)>,
    live_bytes: u64,
    /// Bytes counted for every record written to the partition.
    written: u64,
    /// Writes not sent yet, in the order they were made.
    queue: VecDeque<Write>,
    /// Writes queued or sent, per key.
    pending: BTreeMap<Key, usize>,
    /// Keys with a write sent and not answered.
    busy: BTreeSet<Key>,
    sent: BTreeMap<u64, Write>,
    next: u64,
    commits: BTreeMap<u64, Commit>,
}

impl Store {
    /// Take a record read from the partition, `bytes` long.
    pub(super) fn load(&mut self, key: Key, value: Option<Value>, bytes: u64) {
        let at = self.written;
        self.written += bytes + OVERHEAD;
        match value {
            Some(value) => self.place(key, value, at, bytes + OVERHEAD),
            None => self.unplace(&key),
        }
    }

    /// Count a record of `bytes` read from the partition that is not the
    /// gateway's.
    pub(super) fn skip(&mut self, bytes: u64) {
        self.written += bytes + OVERHEAD;
    }

    fn place(&mut self, key: Key, value: Value, at: u64, bytes: u64) {
        self.unplace(&key);
        self.live_bytes += bytes;
        if !self.pending.contains_key(&key) {
            self.by_age.insert((at, key.clone()));
        }
        self.live.insert(key, Live { value, at, bytes });
    }

    fn unplace(&mut self, key: &Key) {
        if let Some(live) = self.live.remove(key) {
            self.live_bytes -= live.bytes;
            self.by_age.remove(&(live.at, key.clone()));
        }
    }

    /// Queue a write of `key`.
    fn write(&mut self, key: Key, value: Option<Value>, purpose: Purpose) {
        *self.pending.entry(key.clone()).or_default() += 1;
        if let Some(live) = self.live.get(&key) {
            self.by_age.remove(&(live.at, key.clone()));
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
            if self.live_bytes > most && !self.live.contains_key(&key) {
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
            if self.live.contains_key(&key) || self.pending.contains_key(&key) {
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
        if self.live.contains_key(key) && !self.pending.contains_key(key) {
            self.write(key.clone(), None, Purpose::Delete);
        }
    }

    /// The records to send now, in order: each key's oldest unsent write
    /// whose previous write was answered. Live records that a quarter of
    /// `retention` bytes came after are written again first.
    pub(super) fn take(&mut self, retention: u64, most: usize) -> Vec<Outgoing> {
        let threshold = retention / 4;
        while let Some((at, _)) = self.by_age.first()
            && at.saturating_add(threshold) < self.written
            && let Some((_, key)) = self.by_age.pop_first()
        {
            let value = self.live.get(&key).map(|live| live.value.clone());
            self.write(key, value, Purpose::Rewrite);
        }
        let mut out = Vec::new();
        let mut blocked = BTreeSet::new();
        let mut kept = VecDeque::new();
        while let Some(mut write) = self.queue.pop_front() {
            if self.busy.contains(&write.key) || blocked.contains(&write.key) {
                blocked.insert(write.key.clone());
                kept.push_back(write);
                continue;
            }
            let parts = record::encode(&write.key, write.value.as_ref(), most);
            let length: usize = parts.iter().map(Bytes::len).sum();
            write.bytes = length as u64 + OVERHEAD;
            write.at = self.written;
            self.written += write.bytes;
            self.busy.insert(write.key.clone());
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
        self.busy.remove(&key);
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
                    self.place(key.clone(), value, at, bytes);
                }
                Some(Done::Image(key.group().to_owned(), generation, ok))
            }
            (Purpose::Commit { request, slot }, value) => {
                if ok && let Some(value) = value {
                    self.place(key.clone(), value, at, bytes);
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
                self.place(key.clone(), value, at, bytes);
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

    /// One write of `key` was answered: once none is pending, the live
    /// record takes its place by age again.
    fn settle(&mut self, key: Key) {
        let Some(count) = self.pending.get_mut(&key) else {
            return;
        };
        *count -= 1;
        if *count > 0 {
            return;
        }
        self.pending.remove(&key);
        if let Some(live) = self.live.get(&key) {
            self.by_age.insert((live.at, key));
        }
    }

    /// The committed offset of `key`, once stored.
    pub(super) fn offset(&self, key: &Key) -> Option<&Committed> {
        match self.live.get(key).map(|live| &live.value) {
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
        (self.live.range(start..)).map_while(move |(key, live)| match (key, &live.value) {
            (Key::Offset(key), Value::Offset(committed)) if key.group == group => {
                Some((key, committed))
            }
            _ => None,
        })
    }

    /// Whether `group` has a live record or a pending write.
    pub(super) fn holds(&self, group: &str) -> bool {
        of(&self.live, group).next().is_some() || of(&self.pending, group).next().is_some()
    }

    /// Every key of `group` with a live record or a pending write.
    pub(super) fn keys(&self, group: &str) -> BTreeSet<Key> {
        of(&self.live, group)
            .chain(of(&self.pending, group))
            .cloned()
            .collect()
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
