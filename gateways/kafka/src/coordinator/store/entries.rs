//! The keys a coordinator has something of, each with its live record.

use crate::groups::record::{Key, MarkKey, OffsetKey, PendingKey, Value};
use slab::Slab;
use std::collections::{BTreeMap, btree_map};
use std::mem::discriminant;

/// A live record.
#[derive(Debug)]
pub(super) struct Live {
    pub value: Value,
    /// The offset of the first record that said so, or of the mark that did.
    pub version: u64,
    /// Bytes written to the partition before it: no two live records have
    /// the same place.
    pub at: u64,
    /// Its bytes, as counted.
    pub bytes: u64,
}

impl Live {
    /// Whether it stays when `other` of the same key comes: that is an older one
    /// again, or a transaction's mark that another gateway wrote too.
    pub(super) fn outlives(&self, other: &Self) -> bool {
        match (&self.value, &other.value) {
            (Value::Mark(mark), Value::Mark(again)) if self.version != other.version => {
                mark.number >= again.number
            }
            _ => self.version > other.version,
        }
    }
}

/// What the store keeps of one key: kept while the key has a live record
/// or a pending write.
#[derive(Debug)]
pub(super) struct Entry {
    pub key: Key,
    pub live: Option<Live>,
    /// Writes queued or sent.
    pub pending: usize,
    /// Whether one of them is sent and not answered.
    pub busy: bool,
}

/// The entry of every key with a live record or a pending write. A write
/// carries its key's entry, so only queuing it looks its key up.
#[derive(Debug, Default)]
pub(super) struct Entries {
    /// In key order.
    index: BTreeMap<Key, usize>,
    kept: Slab<Entry>,
}

impl Entries {
    /// The entry of `key`, made if it has none.
    pub(super) fn entry(&mut self, key: Key) -> usize {
        match self.index.entry(key) {
            btree_map::Entry::Occupied(found) => *found.get(),
            btree_map::Entry::Vacant(free) => {
                let entry = self.kept.insert(Entry {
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
    pub(super) fn forget(&mut self, entry: usize) {
        if let Some(entry) = self.kept.try_remove(entry) {
            self.index.remove(&entry.key);
        }
    }

    pub(super) fn get(&self, entry: usize) -> Option<&Entry> {
        self.kept.get(entry)
    }

    pub(super) fn get_mut(&mut self, entry: usize) -> Option<&mut Entry> {
        self.kept.get_mut(entry)
    }

    /// The entry of `key`, if it has one.
    pub(super) fn of(&self, key: &Key) -> Option<usize> {
        self.index.get(key).copied()
    }

    /// The live record of `key`.
    pub(super) fn live(&self, key: &Key) -> Option<&Live> {
        self.kept.get(self.of(key)?)?.live.as_ref()
    }

    /// The key of `entry`.
    pub(super) fn key(&self, entry: usize) -> Option<&Key> {
        self.kept.get(entry).map(|kept| &kept.key)
    }

    /// The entries of the offsets that wait for the mark `key`.
    pub(super) fn pending(&self, key: &MarkKey) -> Vec<usize> {
        let first = Key::Pending(PendingKey {
            group: key.group.clone(),
            producer: key.producer,
            topic: String::new(),
            partition: i32::MIN,
        });
        let waits = |found: &Key| {
            matches!(found, Key::Pending(found)
                if found.producer == key.producer && found.group == key.group)
        };
        let pending = self.index.range(first..).take_while(|(key, _)| waits(key));
        pending.map(|(_, entry)| *entry).collect()
    }

    /// The entries of `group`, kind by kind.
    pub(super) fn of_group(&self, group: &str) -> impl Iterator<Item = usize> + use<'_> {
        let group = || group.to_owned();
        let firsts = [
            Key::Group(group()),
            Key::Offset(OffsetKey {
                group: group(),
                topic: String::new(),
                partition: i32::MIN,
            }),
            Key::Pending(PendingKey {
                group: group(),
                producer: i64::MIN,
                topic: String::new(),
                partition: i32::MIN,
            }),
            Key::Mark(MarkKey {
                group: group(),
                producer: i64::MIN,
            }),
        ];
        firsts.into_iter().flat_map(|first| {
            let (kind, group) = (discriminant(&first), first.group().to_owned());
            let keys = self.index.range(first..);
            keys.take_while(move |(key, _)| discriminant(*key) == kind && key.group() == group)
                .map(|(_, entry)| *entry)
        })
    }
}
