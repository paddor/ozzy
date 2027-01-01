//! Detached reads of consecutive operations by number. Selectors locate them,
//! so a read costs the run's extent, not a scan of its segment. The newest
//! segments' selectors stay in memory; an older segment's load through the
//! bounded cold cache.

use super::{
    ActiveReadIndex, Cache, Index, Journal, Scope, Source,
    sources::{cached_operations, extent_reader},
};
use crate::directory::{OperationEnvelope, validate::validate_operation};
use crate::retention::PreparedSegmentLease;
use crate::{
    DecodedOperation, DirectoryError, IndexBuildLimits, JournalIndexError as Error,
    OperationLocation,
};
use std::{cell::RefCell, rc::Rc};

/// Bounds of one run: operations from `first` through `through`, at most
/// `max_operations`, and after the first only while their span fits
/// `max_bytes`.
#[derive(Debug, Clone, Copy)]
pub struct RunLimits {
    /// First operation number to read.
    pub first: u64,
    /// Last operation number the run may include.
    pub through: u64,
    /// Operations at most, at least one.
    pub max_operations: usize,
    /// Physical span after the first operation, nonzero.
    pub max_bytes: usize,
}

/// One captured run from the segment holding its first operation. Its file
/// stays protected until the read settles; execution borrows no owner.
#[derive(Debug)]
pub struct OperationRun {
    scope: Scope,
    /// The segment holding `limits.first`. The run ends with it.
    source: Source,
    limits: RunLimits,
    /// Resolved on the owner when the selectors are in memory.
    located: Option<Vec<OperationLocation>>,
    cold: Rc<RefCell<Cache>>,
    index_limits: IndexBuildLimits,
    _lease: PreparedSegmentLease,
}

impl Index {
    /// Capture a run of operations by number, or `None` when `limits.first`
    /// is outside retained history or beyond `limits.through`.
    pub fn prepare_operation_run(
        &self,
        journal: &Journal,
        limits: RunLimits,
    ) -> Result<Option<OperationRun>, Error> {
        self.check_owner(journal)?;
        if limits.max_operations == 0 || limits.max_bytes == 0 {
            return Err(Error::InvalidReadLimits);
        }
        if limits.first == 0 || limits.first > limits.through {
            return Ok(None);
        }
        let held = self
            .active
            .iter()
            .chain(self.previous.iter())
            .find(|index| index.holds_operation(limits.first));
        let (source, located) = if let Some(index) = held {
            let active = self
                .active
                .as_ref()
                .is_some_and(|active| active.source() == index.source());
            let source = journal.indexed_source(index, active)?;
            (source, Some(locations(index, limits)?))
        } else if let Some(id) = journal.sealed_segment_holding(limits.first) {
            (journal.sealed_record_source(id)?, None)
        } else {
            return Ok(None);
        };
        let lease = journal
            .run
            .pins
            .protect_prepared_segment(source.index.segment_id)
            .map_err(DirectoryError::from)?;
        Ok(Some(OperationRun {
            scope: journal.read_scope(),
            source,
            limits,
            located,
            cold: self.cold.clone(),
            index_limits: self.limits.index,
            _lease: lease,
        }))
    }
}

impl OperationRun {
    /// Read the run from one span of its segment. Each operation is checked
    /// against its selector and the captured epoch and view, and continues
    /// the chain of the one before it.
    pub async fn read(self) -> Result<Vec<DecodedOperation<'static>>, Error> {
        let located = if let Some(located) = self.located {
            located
        } else {
            let (index, through) = cached_operations(
                &self.scope,
                &self.cold,
                self.index_limits,
                self.source,
                self.limits.first,
            )
            .await?;
            // A kept window ends the run at its last operation.
            let through = through.min(self.limits.through);
            locations(
                &index,
                RunLimits {
                    through,
                    ..self.limits
                },
            )?
        };
        let path = self
            .scope
            .root
            .join("segments")
            .join(self.source.reference.file_name());
        let operations = extent_reader(
            &self.scope.access,
            path,
            self.source.index,
            self.scope.limits,
        )
        .operations(&located)
        .await?;
        for (at, operation) in operations.iter().enumerate() {
            validate_operation(
                OperationEnvelope::of(operation),
                self.scope.limits.operations,
                self.scope.configuration_epoch,
                self.scope.promised_view,
            )?;
            if let Some(before) = at.checked_sub(1).map(|before| &operations[before])
                && operation.previous_digest != before.digest
            {
                return Err(Error::InconsistentActiveIndex);
            }
        }
        Ok(operations)
    }
}

/// The selectors of the run `index` holds from `limits.first`.
fn locations(index: &ActiveReadIndex, limits: RunLimits) -> Result<Vec<OperationLocation>, Error> {
    let start = index
        .operation(limits.first)
        .ok_or(Error::InconsistentActiveIndex)?;
    let mut located = vec![start];
    while located.len() < limits.max_operations {
        let Some(number) = limits
            .first
            .checked_add(located.len() as u64)
            .filter(|number| *number <= limits.through && index.holds_operation(*number))
        else {
            break;
        };
        let next = index
            .operation(number)
            .ok_or(Error::InconsistentActiveIndex)?;
        let span = (next.entry_offset + next.entry_bytes).saturating_sub(start.entry_offset);
        if span > limits.max_bytes as u64 {
            break;
        }
        located.push(next);
    }
    Ok(located)
}
