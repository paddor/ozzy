//! Shard-local catalog. No cache borrow survives an asynchronous file job.

use std::{cell::RefCell, collections::BTreeMap, ops::ControlFlow, path::PathBuf, rc::Rc};

use super::{
    HOT_INDEX_CAPACITY, IndexCache, IndexCatalogError as Error, IndexedOffsetLocation,
    IndexedOperation, IndexedOperationLocation, OFFSET_HINT_CAPACITY, OffsetHint, validate_sources,
};
use crate::{
    IndexLimits, IndexSource, ScheduleIndexEntry, SegmentIndex, async_files::Access,
    segment_index_name,
};
use ozzy_journal::operation::{HeldPosition, ReleaseKey};
use ozzy_proto::{Offset, OperationId, PartitionIncarnation};

/// Release key of each partition's last scheduled record in one source.
type LastSchedules = Box<[(PartitionIncarnation, ReleaseKey)]>;

/// The scheduled records with the smallest keys seen so far.
struct Smallest<K> {
    rows: BTreeMap<K, ScheduleIndexEntry>,
    limit: usize,
}

impl<K: Ord> Smallest<K> {
    const fn new(limit: usize) -> Self {
        Self {
            rows: BTreeMap::new(),
            limit,
        }
    }

    /// Keep `entry` unless there are `limit` smaller ones already.
    fn keep(&mut self, key: K, entry: ScheduleIndexEntry) -> bool {
        if self.rows.len() == self.limit {
            if (self.rows.last_key_value()).is_none_or(|(last, _)| *last < key) {
                return false;
            }
            self.rows.pop_last();
        }
        self.rows.insert(key, entry);
        true
    }

    /// The kept records in key order.
    fn into_vec(self) -> Vec<ScheduleIndexEntry> {
        self.rows.into_values().collect()
    }
}

/// File lifetime protection belongs to the containing journal snapshot.
#[derive(Debug, Clone)]
pub(crate) struct Catalog {
    access: Access,
    /// The `indexes` directory of the store.
    directory: PathBuf,
    /// The sealed segments, oldest first.
    sources: Rc<[IndexSource]>,
    /// Last scheduled-record key per partition, one list per source.
    schedules: Rc<[LastSchedules]>,
    limits: IndexLimits,
    chunk: usize,
    /// Shared by all clones.
    cache: Rc<RefCell<IndexCache>>,
}

impl Catalog {
    /// Every sealed source, oldest first.
    pub(crate) fn sources(&self) -> &[IndexSource] {
        &self.sources
    }

    pub(crate) async fn open(
        access: Access,
        directory: PathBuf,
        sources: Vec<IndexSource>,
        limits: IndexLimits,
        chunk: usize,
    ) -> Result<Self, Error> {
        let handle = access.open_directory(directory.clone()).await?;
        access.done(ozzy_io::Operation::Close { handle }).await?;
        let empty = Self {
            access,
            directory,
            sources: Rc::default(),
            schedules: Rc::default(),
            limits,
            chunk,
            cache: Rc::new(RefCell::new(IndexCache::new(0))),
        };
        empty.follow(sources).await
    }

    /// A catalog of `sources` that reads only the indexes this one does not
    /// hold. The filters and cached indexes of the others move to it; without
    /// them this one still answers, but reads more.
    pub(crate) async fn follow(&self, sources: Vec<IndexSource>) -> Result<Self, Error> {
        validate_sources(&sources)?;
        let mut cache = IndexCache::new(sources.len());
        let mut schedules = Vec::with_capacity(sources.len());
        for (at, source) in sources.iter().enumerate() {
            if let Some(held) = self.position(*source) {
                cache.adopt(at, &mut self.cache.borrow_mut(), held, *source);
                schedules.push(self.schedules[held].clone());
                continue;
            }
            let index = crate::index_builder::asynchronous::open(
                &self.access,
                self.directory.join(segment_index_name(*source)),
                *source,
                self.limits,
                self.chunk,
            )
            .await?;
            cache.filter(at, &index);
            schedules.push(index.view().last_schedules().into_boxed_slice());
            if cache.hot.len() < HOT_INDEX_CAPACITY {
                cache.hot.push_back(index);
            }
        }
        Ok(Self {
            access: self.access.clone(),
            directory: self.directory.clone(),
            sources: sources.into(),
            schedules: schedules.into(),
            limits: self.limits,
            chunk: self.chunk,
            cache: Rc::new(RefCell::new(cache)),
        })
    }

    /// Keep only sources of segments from `segment_id` on. Their cached
    /// indexes and operation filters move to the narrowed catalog; offset
    /// hints start over.
    pub(crate) fn retain_from(&self, segment_id: u64) -> Self {
        // Sources ascend by segment, so the kept ones are a suffix.
        let first = self
            .sources
            .partition_point(|source| source.segment_id < segment_id);
        let sources: Rc<[IndexSource]> = self.sources[first..].into();
        let mut old = self.cache.borrow_mut();
        let mut cache = IndexCache::new(0);
        cache.hot.extend(
            std::mem::take(&mut old.hot)
                .into_iter()
                .filter(|index| index.source().segment_id >= segment_id),
        );
        let kept = first.min(old.filters.len());
        cache.filters = old.filters.split_off(kept);
        cache.filtered_ids = cache
            .filters
            .iter()
            .flatten()
            .map(|filter| filter.0.len())
            .sum();
        drop(old);
        Self {
            access: self.access.clone(),
            directory: self.directory.clone(),
            sources,
            schedules: self.schedules[first..].into(),
            limits: self.limits,
            chunk: self.chunk,
            cache: Rc::new(RefCell::new(cache)),
        }
    }

    /// Release key of the partition's last scheduled record in each source
    /// holding one, oldest source first.
    pub(crate) fn last_schedules(
        &self,
        partition: PartitionIncarnation,
    ) -> impl Iterator<Item = (IndexSource, ReleaseKey)> + '_ {
        self.sources
            .iter()
            .zip(self.schedules.iter())
            .filter_map(move |(source, last)| {
                let at = last
                    .binary_search_by(|(candidate, _)| {
                        candidate.as_bytes().cmp(partition.as_bytes())
                    })
                    .ok()?;
                Some((*source, last[at].1))
            })
    }

    /// The partition's first `limit` scheduled records after `after`, or
    /// from its first one, in release order across every source. Rows
    /// before `from` were carried or released and are skipped. Only sources
    /// with a later record and an operation from `from` on are read.
    pub(crate) async fn schedules_after(
        &self,
        partition: PartitionIncarnation,
        after: Option<ReleaseKey>,
        from: HeldPosition,
        limit: usize,
    ) -> Result<Vec<ScheduleIndexEntry>, Error> {
        let mut rows = Smallest::new(limit);
        self.visit_schedules(
            partition,
            after,
            |source| source.last_op_number >= from.operation,
            |entry| {
                if entry.record.position() < from || rows.keep(entry.key, entry) {
                    ControlFlow::Continue(())
                } else {
                    // Later rows of this source sort after every kept one.
                    ControlFlow::Break(())
                }
            },
        )
        .await?;
        Ok(rows.into_vec())
    }

    /// The partition's first `limit` scheduled records after `after` at
    /// positions from `from` up to `through`, in position order, and the
    /// record bytes of every one there. Only sources holding operations in
    /// that range are read.
    pub(crate) async fn schedules_between(
        &self,
        partition: PartitionIncarnation,
        after: Option<ReleaseKey>,
        (from, through): (HeldPosition, HeldPosition),
        limit: usize,
    ) -> Result<(Vec<ScheduleIndexEntry>, u64), Error> {
        let mut rows = Smallest::new(limit);
        let mut bytes = 0_u64;
        self.visit_schedules(
            partition,
            after,
            |source| {
                source.last_op_number >= from.operation
                    && source.first_op_number <= through.operation
            },
            |entry| {
                let position = entry.record.position();
                if position >= from && position < through {
                    bytes += u64::from(entry.record.bytes);
                    rows.keep(position, entry);
                }
                ControlFlow::Continue(())
            },
        )
        .await?;
        Ok((rows.into_vec(), bytes))
    }

    /// Hand `visit` the partition's scheduled records after `after`, or from
    /// its first one, in release order per source, until it breaks off that
    /// source. Reads only sources that `wanted` takes and that hold such a
    /// record.
    async fn visit_schedules(
        &self,
        partition: PartitionIncarnation,
        after: Option<ReleaseKey>,
        wanted: impl Fn(&IndexSource) -> bool,
        mut visit: impl FnMut(ScheduleIndexEntry) -> ControlFlow<()>,
    ) -> Result<(), Error> {
        let mut budget = crate::cooperative::Budget::default();
        let sources: Vec<_> = self
            .last_schedules(partition)
            .filter(|(source, last)| wanted(source) && after.is_none_or(|after| *last > after))
            .map(|(source, _)| source)
            .collect();
        for source in sources {
            let mut visited = 0;
            self.with_source(source, |index| {
                for entry in index.view().schedules_after(partition, after) {
                    visited += 1;
                    if visit(entry).is_break() {
                        break;
                    }
                }
                Ok(Some(()))
            })
            .await?;
            budget
                .charge(visited * crate::SCHEDULE_INDEX_ENTRY_BYTES + 4096)
                .await;
        }
        Ok(())
    }

    pub(crate) async fn find_offset(
        &self,
        partition: PartitionIncarnation,
        offset: Offset,
        through: u64,
    ) -> Result<Option<IndexedOffsetLocation>, Error> {
        let hint = self
            .cache
            .borrow()
            .offset_hints
            .iter()
            .find(|hint| hint.partition == partition)
            .copied();
        if let Some(hint) = hint {
            if let Some(location) = self
                .offset_in(hint.source_index, partition, offset, through)
                .await?
            {
                return Ok(Some(location));
            }
            let forward = hint.source_index + 1..self.sources.len();
            let backward = (0..hint.source_index).rev();
            return if offset > hint.offset {
                self.offset_in_many(forward.chain(backward), partition, offset, through)
                    .await
            } else {
                self.offset_in_many(backward.chain(forward), partition, offset, through)
                    .await
            };
        }
        let hot = self.hot_sources(through);
        for source in &hot {
            // Hot sources come from this catalog; anything else is searched below.
            let Ok(at) = self
                .sources
                .binary_search_by_key(&source.segment_id, |s| s.segment_id)
            else {
                continue;
            };
            if let Some(location) = self.offset_in(at, partition, offset, through).await? {
                return Ok(Some(location));
            }
        }
        self.offset_in_many(
            (0..self.sources.len())
                .rev()
                .filter(|at| !hot.contains(&self.sources[*at])),
            partition,
            offset,
            through,
        )
        .await
    }

    async fn offset_in_many(
        &self,
        indices: impl Iterator<Item = usize>,
        partition: PartitionIncarnation,
        offset: Offset,
        through: u64,
    ) -> Result<Option<IndexedOffsetLocation>, Error> {
        for at in indices {
            if let Some(location) = self.offset_in(at, partition, offset, through).await? {
                return Ok(Some(location));
            }
        }
        Ok(None)
    }

    /// Look for `offset` in the source at `at` only. A hit becomes the hint for
    /// the partition's next search.
    async fn offset_in(
        &self,
        at: usize,
        partition: PartitionIncarnation,
        offset: Offset,
        through: u64,
    ) -> Result<Option<IndexedOffsetLocation>, Error> {
        let source = self.sources[at];
        if source.first_op_number > through {
            return Ok(None);
        }
        let entry = self
            .with_source(source, |index| Ok(index.find_offset(partition, offset)))
            .await?;
        let Some(entry) = entry.filter(|entry| entry.location.operation.op_number <= through)
        else {
            return Ok(None);
        };
        let mut cache = self.cache.borrow_mut();
        if let Some(at) = cache
            .offset_hints
            .iter()
            .position(|hint| hint.partition == partition)
        {
            cache.offset_hints.remove(at);
        } else if cache.offset_hints.len() == OFFSET_HINT_CAPACITY {
            cache.offset_hints.pop_back();
        }
        cache.offset_hints.push_front(OffsetHint {
            partition,
            offset,
            source_index: at,
        });
        Ok(Some(IndexedOffsetLocation { source, entry }))
    }

    /// Whether the resident filters rule `id` out of every source.
    pub(crate) fn lacks_operation(&self, id: OperationId) -> bool {
        let cache = self.cache.borrow();
        (0..self.sources.len()).all(|at| cache.lacks(at, id))
    }

    pub(crate) async fn find_operation(
        &self,
        id: OperationId,
        through: u64,
    ) -> Result<Option<IndexedOperationLocation>, Error> {
        // An identity retried after the operation floor forgot it has one
        // claim per retry, so a hit in a hot older source still checks the
        // newer ones. Newer misses mostly skip through resident IDs.
        let hot = self.hot_sources(through);
        let mut newest: Option<IndexedOperationLocation> = None;
        for source in hot
            .iter()
            .chain(self.sources.iter().rev().filter(|s| !hot.contains(s)))
        {
            if source.first_op_number > through
                || newest.is_some_and(|found| found.source.segment_id >= source.segment_id)
                || self
                    .position(*source)
                    .is_some_and(|at| self.cache.borrow().lacks(at, id))
            {
                continue;
            }
            // An index that holds the ID at all stays hot, as for an operation
            // replayed against its own segment, whose claim lies past `through`.
            if let Some(Some(entry)) = self
                .with_source(*source, |index| {
                    Ok(index
                        .find_operation(id, u64::MAX)
                        .map(|_| index.find_operation(id, through)))
                })
                .await?
            {
                newest = Some(IndexedOperationLocation {
                    source: *source,
                    entry,
                });
            }
        }
        Ok(newest)
    }

    pub(crate) async fn find_operation_number(
        &self,
        number: u64,
        through: u64,
    ) -> Result<Option<IndexedOperation>, Error> {
        if number == 0 || number > through {
            return Ok(None);
        }
        let at = self
            .sources
            .partition_point(|source| source.last_op_number < number);
        let Some(source) = self
            .sources
            .get(at)
            .copied()
            .filter(|source| source.first_op_number <= number)
        else {
            return Ok(None);
        };
        let location = self
            .with_source(source, |index| Ok(index.find_operation_number(number)))
            .await?
            .ok_or(Error::InconsistentIndex)?;
        Ok(Some(IndexedOperation { source, location }))
    }

    /// Position of exactly `source` in this catalog.
    fn position(&self, source: IndexSource) -> Option<usize> {
        self.sources
            .binary_search_by_key(&source.segment_id, |s| s.segment_id)
            .ok()
            .filter(|at| self.sources[*at] == source)
    }

    fn hot_sources(&self, through: u64) -> smallvec::SmallVec<[IndexSource; HOT_INDEX_CAPACITY]> {
        self.cache
            .borrow()
            .hot
            .iter()
            .map(SegmentIndex::source)
            .filter(|source| source.first_op_number <= through)
            .collect()
    }

    /// Look something up in the index of `source`, which is read if it is not
    /// one of the hot ones. An index with an answer stays hot.
    pub(crate) async fn with_source<T>(
        &self,
        source: IndexSource,
        lookup: impl FnOnce(&SegmentIndex) -> Result<Option<T>, Error>,
    ) -> Result<Option<T>, Error> {
        // Release the cache before running the caller's lookup.
        let cached = {
            let mut cache = self.cache.borrow_mut();
            let at = cache.hot.iter().position(|index| index.source() == source);
            at.and_then(|at| cache.hot.remove(at))
        };
        if let Some(index) = cached {
            let result = lookup(&index);
            self.cache.borrow_mut().hot.push_front(index);
            return result;
        }
        let index = crate::index_builder::asynchronous::open(
            &self.access,
            self.directory.join(segment_index_name(source)),
            source,
            self.limits,
            self.chunk,
        )
        .await?;
        if let Some(at) = self.position(source) {
            self.cache.borrow_mut().filter(at, &index);
        }
        let result = lookup(&index)?;
        if result.is_some() {
            let mut cache = self.cache.borrow_mut();
            // Another lookup may have completed while this one was waiting.
            if let Some(at) = cache.hot.iter().position(|index| index.source() == source) {
                cache.hot.remove(at);
            } else if cache.hot.len() == HOT_INDEX_CAPACITY {
                cache.hot.pop_back();
            }
            cache.hot.push_front(index);
        }
        Ok(result)
    }
}
