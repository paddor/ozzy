//! One detached bounded read: cold source selection, index loading, and the
//! record visit.

use super::{
    ActiveReadIndex, Admission, Cache, CaptureLimits, CapturedReadEntries, ReadRange, Scope,
    Selection, Source,
    sources::{cached_index, extent_reader},
};
use crate::JournalIndexError as Error;
use crate::reader::{COLD_RUNS, CachedOperation, ResidentOperations, asynchronous::Extents};
use crate::retention::PreparedSegmentLease;
use crate::{IndexBuildLimits, IndexedReadError, OperationLocation, RecordSpan};
use ozzy_journal::ReadLimits;
use ozzy_proto::Offset;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

/// Captured visibility and temporary deletion protection. Execution borrows no
/// journal/index owner. Later writes, rolls, or replacement cannot enlarge it.
#[derive(Debug)]
pub struct Read {
    pub(super) scope: Scope,
    pub(super) selection: Selection,
    /// The owner's cache, which takes the indexes that this read loads.
    pub(super) cold: Rc<RefCell<Cache>>,
    pub(super) index_limits: IndexBuildLimits,
    pub(super) range: ReadRange,
    pub(super) limits: ReadLimits,
    pub(super) _leases: Vec<PreparedSegmentLease>,
    pub(super) _admission: Admission,
}

/// Where a read finds the operations it selected.
#[expect(clippy::large_enum_variant, reason = "a read has one, on its stack")]
enum Stored<'a> {
    Memory(&'a ResidentOperations),
    Disk(Extents<'a>),
}

/// How many leading records of `span` fit the remaining byte budget,
/// charging them to `bytes`. The first record of a read always fits.
fn fitting(span: &RecordSpan<'_>, first: bool, bytes: &mut usize, max_bytes: usize) -> usize {
    let mut allowed = 0;
    for record in span.records() {
        let size = record.payload_bytes();
        if (!first || allowed != 0) && size > max_bytes.saturating_sub(*bytes) {
            break;
        }
        *bytes = bytes.saturating_add(size);
        allowed += 1;
    }
    allowed
}

impl Read {
    /// Where the first selected operation is, if an index in memory names it.
    #[cfg(test)]
    pub(crate) fn first_operation(&self) -> Option<OperationLocation> {
        let Selection::Indexed { entries, .. } = &self.selection else {
            return None;
        };
        entries.operations().next()
    }

    /// Detach a fully resident selection with no file access or payload copy.
    /// Releases file protection and the I/O slot; the caller must retain its
    /// own bounded output/transport admission while these payloads stay alive.
    #[expect(
        clippy::result_large_err,
        reason = "return cold capture without per-read allocation"
    )]
    pub fn into_resident(self) -> Result<crate::ResidentRecordRead, Self> {
        let Selection::Indexed {
            source,
            entries,
            resident: Some(records),
        } = self.selection
        else {
            return Err(self);
        };
        Ok(crate::ResidentRecordRead::from_captured(
            source.index,
            entries,
            records,
            self.limits,
        ))
    }

    async fn select_cold(
        &self,
        sources: &[Source],
    ) -> Result<(Source, CapturedReadEntries), Error> {
        let cached = self.cold.borrow().covering(sources, self.range);
        if let Some((source, index)) = cached {
            return self.capture_index(source, &index);
        }
        for source in sources
            .iter()
            .rev()
            .filter(|source| source.index.first_op_number <= self.range.through)
        {
            if self.cold.borrow().excludes(source, self.range) {
                continue;
            }
            let index = self.load_index(*source).await?;
            let mut cold = self.cold.borrow_mut();
            cold.note_span(&index, self.range.partition);
            if self.range.starts_in(&index) {
                // An index too large to keep whole still serves the reads
                // that follow this one through a window.
                cold.remember_window(&index, self.range);
                drop(cold);
                return self.capture_index(*source, &index);
            }
        }
        Err(Error::MissingOffset(self.range.start))
    }

    fn capture_index(
        &self,
        source: Source,
        index: &ActiveReadIndex,
    ) -> Result<(Source, CapturedReadEntries), Error> {
        let entries = self.range.capture(
            index,
            CaptureLimits {
                records: self.limits.max_records,
                runs: COLD_RUNS,
                bytes: self.limits.max_bytes,
            },
        )?;
        Ok((source, entries))
    }

    /// Captured entries, or those of the cold source holding the range start,
    /// with any resident operations.
    async fn entries(
        &self,
    ) -> Result<(Source, CapturedReadEntries, Option<&ResidentOperations>), Error> {
        match &self.selection {
            Selection::Indexed {
                source,
                entries,
                resident,
            } => Ok((*source, entries.clone(), resident.as_ref())),
            Selection::Cold(sources) => {
                let (source, entries) = self.select_cold(sources).await?;
                Ok((source, entries, None))
            }
        }
    }

    async fn load_index(&self, source: Source) -> Result<Rc<ActiveReadIndex>, Error> {
        cached_index(&self.scope, &self.cold, self.index_limits, source).await
    }

    /// Load the operations this read covers, within the same byte bound as
    /// `visit`, and detach them as a RAM selection. Delivery then shares
    /// stored batches as written, compressed ones included, without decoding
    /// or copying them. File protection and the read slot end here.
    ///
    /// A reply carries a large compressed batch whole and alone, so one ends
    /// the selection. Operations past it would be loaded only to be
    /// dropped and read again by the next reply.
    pub async fn load(self) -> Result<crate::ResidentRecordRead, Error> {
        let (source, mut entries, resident) = self.entries().await?;
        if let Some(resident) = resident {
            return Ok(crate::ResidentRecordRead::from_captured(
                source.index,
                entries,
                resident.clone(),
                self.limits,
            ));
        }
        let mut extents = self.extents(source, &entries);
        let mut loaded: Vec<Arc<CachedOperation>> = Vec::new();
        let mut bytes = 0usize;
        let mut runs = 0;
        for (entry, count) in entries.clone().ranges() {
            let fresh = loaded
                .last()
                .is_none_or(|operation| !operation.holds(entry));
            if fresh {
                if runs != 0 && bytes >= self.limits.max_bytes {
                    break;
                }
                let operation = extents.load(entry).await?;
                loaded.push(Arc::new(operation.sharing_extent()));
            }
            let batch = loaded[loaded.len() - 1].select(entry)?;
            let span = batch.span(entry, count)?;
            let alone = span.goes_alone();
            if alone && runs != 0 {
                if fresh {
                    loaded.pop();
                }
                break;
            }
            let allowed = fitting(&span, runs == 0, &mut bytes, self.limits.max_bytes);
            runs += 1;
            if alone || allowed != count {
                break;
            }
        }
        entries.truncate(runs);
        self.cold.borrow_mut().keep_run(extents.rest());
        // Only a large first record exceeds the bound; it is delivered too.
        let limits = ReadLimits {
            max_bytes: self.limits.max_bytes.max(bytes),
            ..self.limits
        };
        Ok(crate::ResidentRecordRead::from_captured(
            source.index,
            entries,
            ResidentOperations::loaded(source.index, loaded),
            limits,
        ))
    }

    /// Visit borrowed spans, loading each operation once per read. A callback
    /// may consume fewer records to enforce its own output/part budget.
    /// Returned offset is exclusive. A large first record may exceed
    /// `max_bytes`, matching the journal read contract and avoiding a stuck reader.
    pub async fn visit(
        self,
        mut receive: impl FnMut(&RecordSpan<'_>) -> usize,
    ) -> Result<Offset, Error> {
        if self.range.start == self.range.end {
            return Ok(self.range.start);
        }
        let (source, entries, resident) = self.entries().await?;
        let mut next = self.range.start;
        let mut bytes = 0usize;
        let mut stored = match resident {
            Some(operations) => Stored::Memory(operations),
            None => Stored::Disk(self.extents(source, &entries)),
        };
        let mut loaded: Option<(OperationLocation, CachedOperation)> = None;
        for (entry, count) in entries.ranges() {
            let batch = match &mut stored {
                Stored::Memory(operations) => operations.select(source.index, entry)?,
                Stored::Disk(extents) => {
                    let operation = match loaded.take() {
                        Some(current) if current.0 == entry.location.operation => current,
                        _ => (entry.location.operation, extents.load(entry).await?),
                    };
                    loaded.insert(operation).1.select(entry)?
                }
            };
            let span = batch.span(entry, count)?;
            let first = next == self.range.start;
            let allowed = fitting(&span, first, &mut bytes, self.limits.max_bytes);
            if allowed == 0 {
                break;
            }
            let span = batch.span(entry, allowed)?;
            let consumed = receive(&span);
            if consumed > allowed {
                return Err(IndexedReadError::InvalidSelector.into());
            }
            next = Offset::new(
                next.get()
                    .checked_add(consumed as u64)
                    .ok_or(Error::OffsetExhausted)?,
            );
            if consumed != count {
                break;
            }
        }
        if let Stored::Disk(extents) = stored {
            self.cold.borrow_mut().keep_run(extents.rest());
        }
        Ok(next)
    }

    /// Loads the operations of `entries` from their cold source segment.
    fn extents(&self, source: Source, entries: &CapturedReadEntries) -> Extents<'_> {
        let path = self
            .scope
            .root
            .join("segments")
            .join(source.reference.file_name());
        let mut cold = self.cold.borrow_mut();
        Extents::new(
            extent_reader(&self.scope.access, path, source.index, self.scope.limits),
            entries.operations(),
            cold.take_run(),
            cold.budget(),
        )
    }
}
