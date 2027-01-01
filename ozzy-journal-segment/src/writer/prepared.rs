//! Owned physical output. Preparation changes no written/durable boundary.

use super::{
    CanonicalOperation, CodecError, Digest, FinalizedGroup, PreparedGroupBodies, SegmentState,
    WriterError, WriterPosition, finalize_group_bodies, io,
};

/// The step of one encoded group: once written, it moves the writer from
/// `before` to `after`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WritePlan {
    pub(crate) before: WriterPosition,
    pub(crate) after: WriterPosition,
    /// Structural digest of the group.
    digest: Digest,
}

/// Immutable placement captured by the journal owner. Encoding may run elsewhere;
/// only `complete_write` can install the resulting plan on the original writer.
#[derive(Debug)]
pub(crate) struct WriteLayout {
    pub(crate) header: crate::SegmentHeader,
    pub(crate) before: WriterPosition,
    pub(crate) group_number: u64,
}

impl WriteLayout {
    pub(crate) fn plan(
        &self,
        finalized: FinalizedGroup,
        body_bytes: usize,
    ) -> Result<WritePlan, WriterError> {
        self.group_number
            .checked_add(1)
            .ok_or(WriterError::GroupNumberExhausted)?;
        let decoded_body_bytes = self
            .before
            .decoded_body_bytes
            .checked_add(body_bytes)
            .ok_or(CodecError::LengthOverflow)?;
        Ok(WritePlan {
            before: self.before,
            after: WriterPosition {
                generation: self.before.generation,
                segment_id: self.header.segment_id(),
                group_number: self.group_number,
                end_offset: finalized.end_offset,
                decoded_body_bytes,
                next_chain: finalized.next_chain,
            },
            digest: finalized.digest,
        })
    }
}

impl SegmentState {
    pub(crate) fn take_encode_buffer(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.encode_buffer)
    }

    pub(crate) fn preencode_owned_bodies<'a>(
        &mut self,
        bodies: impl Iterator<Item = &'a [u8]>,
    ) -> Result<PreparedGroupBodies, WriterError> {
        self.require_healthy()?;
        Ok(crate::codec::prepare_group_bodies(
            bodies,
            std::mem::take(&mut self.encode_buffer),
        )?)
    }

    pub(crate) fn plan_write(
        &self,
        finalized: FinalizedGroup,
        body_bytes: usize,
    ) -> Result<WritePlan, WriterError> {
        self.require_healthy()?;
        self.write_layout().plan(finalized, body_bytes)
    }

    pub(crate) fn write_layout(&self) -> WriteLayout {
        WriteLayout {
            header: self.header.clone(),
            before: self.written,
            group_number: self.next_group_number,
        }
    }

    /// Finish `prepared` as the next group. Returns its bytes, and the plan for
    /// `complete_write`. Nothing has moved yet.
    pub(crate) fn prepare_owned_encoded(
        &mut self,
        operations: &[CanonicalOperation<'_>],
        digests: &[Digest],
        mut prepared: PreparedGroupBodies,
    ) -> Result<(WritePlan, Vec<u8>), WriterError> {
        self.require_healthy()?;
        let result = finalize_group_bodies(
            &self.header,
            crate::codec::GroupWrite {
                start: crate::GroupStart::new(
                    self.next_group_number,
                    self.written.end_offset,
                    self.written.next_chain,
                ),
                durable_through: self.durable.group_number,
            },
            operations,
            digests,
            &mut prepared,
        )
        .map_err(WriterError::from)
        .and_then(|group| self.plan_write(group, prepared.decoded_body_bytes()));
        match result {
            Ok(plan) => Ok((plan, prepared.into_owned_bytes())),
            Err(error) => {
                self.restore_encode_buffer(prepared);
                Err(error)
            }
        }
    }

    /// Install the result of a write. Writes complete in the order of their
    /// plans, and a failed one fences the writer.
    pub(crate) fn complete_write(
        &mut self,
        plan: WritePlan,
        result: io::Result<()>,
    ) -> Result<WriterPosition, WriterError> {
        self.require_healthy()?;
        if self.written != plan.before {
            return Err(WriterError::InvalidSyncPosition);
        }
        if let Err(error) = result {
            self.faulted = true;
            return Err(error.into());
        }
        self.segment_digest.push(plan.digest);
        self.written = plan.after;
        self.next_group_number += 1;
        ozzy_telemetry::count(
            ozzy_telemetry::Event::EncodedGroupBytes,
            plan.after.end_offset - plan.before.end_offset,
        );
        Ok(self.written)
    }
}
