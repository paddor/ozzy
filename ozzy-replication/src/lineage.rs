//! The checks every transferred part of a log passes, whichever way a copy
//! takes it.

use crate::{PipelineLimits, Prefix, PreparedOperation, ReplicationError, Scope};

/// The log that transferred operations must turn out to be a part of.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExpectedLog {
    /// Scope of the view whose log this is.
    pub(crate) scope: Scope,
    /// Whether it may hold operations that this view itself admitted.
    pub(crate) admits_view: bool,
    /// Where it ends.
    pub(crate) accepted: Prefix,
    /// Other positions whose digest is known before the transfer.
    pub(crate) known: [Option<Prefix>; 2],
}

impl ExpectedLog {
    /// Follow the chain from `previous` through one bounded chunk. Returns
    /// the end of the chunk and its body bytes.
    pub(crate) fn follow(
        &self,
        limits: PipelineLimits,
        mut previous: Prefix,
        operations: &[PreparedOperation],
    ) -> Result<(Prefix, usize), ReplicationError> {
        if operations.len() > limits.max_operations {
            return Err(ReplicationError::Capacity);
        }
        let mut body_bytes = 0usize;
        for operation in operations {
            if operation.group_id != self.scope.group_id
                || operation.configuration_epoch != self.scope.configuration_epoch
                || operation.original_view > self.scope.view
                || (operation.original_view == self.scope.view && !self.admits_view)
            {
                return Err(ReplicationError::ScopeMismatch);
            }
            if previous.op.0.checked_add(1) != Some(operation.prefix.op.0) {
                return Err(ReplicationError::HistoryGap);
            }
            if operation.previous_digest != previous.digest || self.contradicts(operation.prefix) {
                return Err(ReplicationError::ConflictingHistory);
            }
            body_bytes = body_bytes
                .checked_add(operation.body_bytes)
                .filter(|bytes| *bytes <= limits.max_body_bytes)
                .ok_or(ReplicationError::Capacity)?;
            previous = operation.prefix;
        }
        Ok((previous, body_bytes))
    }

    fn contradicts(&self, prefix: Prefix) -> bool {
        prefix.op > self.accepted.op
            || std::iter::once(self.accepted)
                .chain(self.known.into_iter().flatten())
                .any(|known| known.op == prefix.op && known != prefix)
    }
}
