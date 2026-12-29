//! Owned body preparation; no file handle or mutable journal crosses the worker boundary.

use super::{CanonicalOperation, DirectoryError, PreencodedJournalGroup};
use crate::codec::PackedOperation;
use crate::directory::{OperationEnvelope, validate_operation, validate_operation_metadata};
use crate::{DecodeLimits, OperationLimits};
use ozzy_journal::operation::Digest;

/// Captured validation limits and reusable physical output for one encoding job.
/// Segment placement remains the journal owner's responsibility after encoding.
#[derive(Debug)]
pub struct JournalGroupEncoding {
    decode: DecodeLimits,
    operations: OperationLimits,
    configuration_epoch: u64,
    promised_view: u64,
    validated: Option<OperationLimits>,
    output: Vec<u8>,
}

impl JournalGroupEncoding {
    pub(crate) fn captured(
        decode: DecodeLimits,
        operations: OperationLimits,
        configuration_epoch: u64,
        promised_view: u64,
        output: Vec<u8>,
    ) -> Self {
        Self {
            decode,
            operations,
            configuration_epoch,
            promised_view,
            validated: None,
            output,
        }
    }

    /// The owner already decoded every body of the group with `limits`. When
    /// they equal the journal's own limits, encoding skips only the body walk;
    /// envelope, digest, and storage bounds remain checked. Other limits
    /// keep full validation.
    #[must_use]
    pub const fn with_validated_bodies(mut self, limits: OperationLimits) -> Self {
        self.validated = Some(limits);
        self
    }

    fn body_check(&self) -> BodyCheck {
        if self.validated == Some(self.operations) {
            BodyCheck::Metadata
        } else {
            BodyCheck::Full
        }
    }

    /// Validate one operation as far as `body` requires.
    fn check(
        &self,
        envelope: OperationEnvelope<'_>,
        body: BodyCheck,
    ) -> Result<(), DirectoryError> {
        match body {
            BodyCheck::Full => {
                validate_operation(
                    envelope,
                    self.operations,
                    self.configuration_epoch,
                    self.promised_view,
                )?;
            }
            BodyCheck::Metadata => {
                validate_operation_metadata(
                    envelope,
                    self.configuration_epoch,
                    self.promised_view,
                )?;
            }
        }
        Ok(())
    }

    /// Validate each operation under this job's limits and authority, then
    /// describe its header and body size beside its body digest. The caller
    /// computed that digest from this exact immutable body.
    fn describe<'a>(
        &self,
        operations: impl ExactSizeIterator<Item = (CanonicalOperation<'a>, Digest)>,
    ) -> Result<Vec<PackedOperation>, DirectoryError> {
        if operations.len() == 0 {
            return Err(crate::CodecError::EmptyGroup.into());
        }
        require_limit("group entries", operations.len(), self.decode.max_entries)?;
        let body_check = self.body_check();
        let mut body_bytes = 0usize;
        let mut descriptors = Vec::with_capacity(operations.len());
        for (operation, body_digest) in operations {
            let envelope = OperationEnvelope {
                kind: operation.kind,
                body: operation.body,
                op_number: operation.op_number,
                configuration_epoch: operation.configuration_epoch,
                original_view: operation.original_view,
            };
            self.check(envelope, body_check)?;
            body_bytes = body_bytes
                .checked_add(operation.body.len())
                .ok_or(crate::CodecError::LengthOverflow)?;
            require_limit(
                "decoded operation bytes",
                operation.body.len(),
                self.decode.max_decoded_body_bytes,
            )?;
            require_limit(
                "decoded group bytes",
                body_bytes,
                self.decode.max_group_decoded_body_bytes,
            )?;
            descriptors.push(PackedOperation {
                header: operation.header(),
                body_bytes: operation.body.len(),
                body_digest,
            });
        }
        Ok(descriptors)
    }

    /// Keep canonical raw bodies shared; allocate only headers and group framing.
    pub fn encode(
        self,
        operations: Vec<super::SharedJournalOperation>,
    ) -> Result<PreencodedJournalGroup, DirectoryError> {
        let descriptors =
            self.describe(operations.iter().map(|op| (op.canonical(), op.body_digest)))?;
        let bodies = crate::codec::prepare_raw_group_extents(
            operations.iter().map(|op| op.body.as_ref()),
            self.output,
        )?;
        Ok(PreencodedJournalGroup {
            operations: descriptors,
            bodies,
            shared: operations.into_iter().map(|op| op.body).collect(),
        })
    }
}

/// How much of each body encoding walks again before describing it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BodyCheck {
    /// Walk the whole body. A compressed payload is not decoded.
    Full,
    /// The caller decoded every body with the journal's limits.
    Metadata,
}

fn require_limit(kind: &'static str, actual: usize, limit: usize) -> Result<(), DirectoryError> {
    if actual > limit {
        Err(crate::CodecError::LimitExceeded {
            kind,
            actual,
            limit,
        }
        .into())
    } else {
        Ok(())
    }
}
