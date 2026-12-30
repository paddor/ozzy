//! Stored batches kept in their encoding beside others in one message.

use super::super::batches::{HEAD_BYTES, TAG, head};
use super::shared::PreparedBlock;
use super::{CodecError, RecordsEncoder, data};
use crate::append::PayloadEncoding;
use crate::layout;

/// The payload holds batches, each behind a head of its own.
#[derive(Debug, Clone, Copy)]
pub(super) struct Batches {
    /// Where the raw records at the end of the payload have their head.
    raw: Option<usize>,
}

impl RecordsEncoder<'_> {
    /// Append one whole validated producer block as stored. Its descriptors are
    /// checked against the declared decoded byte count. Returns false when the
    /// block has no room or the message cannot take more; the caller may
    /// unpack it then. Neither a refusal nor an error changes the message.
    pub fn push_batch(
        &mut self,
        encoding: PayloadEncoding,
        block: PreparedBlock<'_>,
        count: usize,
    ) -> Result<bool, CodecError> {
        if encoding == PayloadEncoding::Raw {
            return Err(CodecError::Profile);
        }
        if self.has_encoded_payload() {
            return Ok(false);
        }
        let encoded = (block.body.get(block.encoded)).ok_or(CodecError::Length)?;
        if encoded.is_empty() {
            return Err(CodecError::Length);
        }
        // Raw records already here get a head as well.
        let first_raw = self.kept.is_none() && !self.is_empty();
        let raw_head = if first_raw { HEAD_BYTES } else { 0 };
        let used = self.payload_bytes();
        let payload = data::sum(&[used, raw_head, HEAD_BYTES, encoded.len()])?;
        let metadata = data::add(self.metadata.len(), block.descriptors.len())?;
        let limits = self.limits.envelope;
        if payload > limits.max_payload_bytes.min(self.payload.capacity())
            || metadata > limits.max_metadata_bytes.min(self.metadata.capacity())
        {
            return Ok(false);
        }
        let first =
            (self.first_offset.checked_add(self.records as u64)).ok_or(CodecError::Length)?;
        let entries = data::validate_raw_record_entries(
            block.descriptors,
            count,
            block.decoded_bytes,
            first,
            self.remaining(),
        )?;
        let records = data::add(self.records, count)?;
        let parts = data::add(self.parts, entries.parts)?;
        let decoded = data::add(self.decoded_payload_bytes, block.decoded_bytes)?;
        let head = head(encoding, encoded.len(), block.decoded_bytes)?;
        if first_raw {
            self.head_raw_prefix()?;
        }
        self.metadata.extend_from_slice(block.descriptors);
        self.payload.extend_from_slice(&head);
        self.payload.extend_from_slice(encoded);
        self.kept = Some(Batches { raw: None });
        self.records = records;
        self.parts = parts;
        layout::patch(self.metadata, self.count_at, (records as u32).to_be_bytes())?;
        self.set_payload_codec(TAG, decoded)?;
        Ok(true)
    }

    /// Put a head before the raw records the message began with.
    fn head_raw_prefix(&mut self) -> Result<(), CodecError> {
        self.materialize()?;
        let bytes = self.payload.len();
        let head = head(PayloadEncoding::Raw, bytes, bytes)?;
        self.payload.extend_from_slice(&head);
        self.payload.rotate_right(HEAD_BYTES);
        Ok(())
    }

    /// Bytes of the head that raw records need before they can follow.
    pub(super) fn raw_head_bytes(&self) -> usize {
        match self.kept {
            Some(Batches { raw: None }) => HEAD_BYTES,
            _ => 0,
        }
    }

    /// Begin raw records behind a kept batch.
    pub(super) fn open_raw(&mut self) -> Result<(), CodecError> {
        if self.raw_head_bytes() != 0 {
            let at = self.payload.len();
            super::frame_capacity(
                self.payload,
                data::add(at, HEAD_BYTES)?,
                self.limits.envelope.max_payload_bytes,
            )?;
            self.payload
                .extend_from_slice(&head(PayloadEncoding::Raw, 0, 0)?);
            self.kept = Some(Batches { raw: Some(at) });
        }
        Ok(())
    }

    /// Bring the head of the raw records at the end up to date.
    pub(super) fn grow_raw(&mut self) -> Result<(), CodecError> {
        if let Some(Batches { raw: Some(at) }) = self.kept {
            let bytes = self
                .payload
                .len()
                .saturating_sub(at.saturating_add(HEAD_BYTES));
            layout::patch(self.payload, at, head(PayloadEncoding::Raw, bytes, bytes)?)?;
        }
        Ok(())
    }

    /// Payload bytes to count against the limit of the message: packed or
    /// unpacked, whichever is more, and the head of raw records to come.
    pub(super) fn payload_bytes_used(&self) -> usize {
        self.payload_bytes()
            .saturating_add(self.raw_head_bytes())
            .max(self.decoded_payload_bytes)
    }
}
