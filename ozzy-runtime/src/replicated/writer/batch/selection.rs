//! Pure request sizing. No payload ownership, queues, sockets, or clocks.

use super::{DataLimits, Error, Fill};
use ozzy_proto::data::DESCRIPTOR_HEAD_BYTES;

/// Records sized for one request, with running totals so a partial selection
/// resumes with records queued later instead of sizing its records again.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Selection {
    pub(super) records: usize,
    /// Payload bytes, before compression of the request.
    pub(super) bytes: usize,
    /// Nothing more fits, or the target size is reached: do not wait for more.
    pub(super) full: bool,
    /// Whether the selected records are scheduled; one request never mixes.
    pub(super) scheduled: Option<bool>,
    /// Metadata bytes, including the request's fixed part.
    metadata: usize,
    parts: usize,
}

impl Selection {
    /// An empty selection whose request metadata starts at `fixed` bytes.
    pub(super) const fn new(fixed: usize) -> Self {
        Self {
            records: 0,
            bytes: 0,
            full: false,
            scheduled: None,
            metadata: fixed,
            parts: 0,
        }
    }

    /// Add the shapes that follow the selected records until one does not fit.
    /// Shapes are (bytes, part count, scheduled). A soft target
    /// never splits a record; hard packet limits also apply to singletons. A
    /// change between scheduled and immediate records ends the request.
    pub(super) fn extend(
        &mut self,
        shapes: impl Iterator<Item = (usize, usize, bool)>,
        limits: DataLimits,
        target_bytes: usize,
        cap: usize,
    ) -> Result<(), Error> {
        let payload_limit = limits.envelope.max_payload_bytes;
        let metadata_limit = limits.envelope.max_metadata_bytes;
        for (bytes, record_parts, scheduled) in shapes {
            if self.scheduled.is_some_and(|kind| kind != scheduled) {
                self.full = true;
                break;
            }
            // A scheduled record also carries its due time.
            let descriptors = record_parts
                .checked_mul(4)
                .and_then(|bytes| bytes.checked_add(DESCRIPTOR_HEAD_BYTES))
                .and_then(|bytes| bytes.checked_add(if scheduled { 8 } else { 0 }))
                .ok_or(Error::Configuration)?;
            let metadata_room = metadata_limit.saturating_sub(self.metadata);
            if self.records == 0
                && (!(1..=limits.max_parts).contains(&record_parts)
                    || descriptors > metadata_room
                    || bytes > payload_limit.min(limits.max_record_bytes))
            {
                return Err(Error::Configuration);
            }
            if self.records == cap
                || bytes > limits.max_record_bytes
                || (self.records != 0
                    && (self.bytes >= target_bytes
                        || bytes > target_bytes.saturating_sub(self.bytes)))
                || record_parts > limits.max_parts.saturating_sub(self.parts)
                || descriptors > metadata_room
                || bytes > payload_limit.saturating_sub(self.bytes)
            {
                self.full = true;
                break;
            }
            self.scheduled = Some(scheduled);
            self.records += 1;
            self.bytes += bytes;
            self.metadata += descriptors;
            self.parts += record_parts;
        }
        self.full |= self.records == cap
            || self.bytes >= target_bytes
            || self.parts == limits.max_parts
            || self.bytes == payload_limit
            || self.metadata == metadata_limit;
        Ok(())
    }

    /// What fills this partial selection if the next records are like these,
    /// with bytes as admission counts them. Rather too little than too much:
    /// sizing them tells whether it is full.
    pub(super) fn full_at(&self, limits: DataLimits, target_bytes: usize, cap: usize) -> Fill {
        let fit = |used: usize, limit: usize| (limit - used) / used.div_ceil(self.records);
        let more = (cap - self.records)
            .min(fit(self.parts, limits.max_parts))
            .min(fit(self.metadata, limits.envelope.max_metadata_bytes));
        // Admission also charges the length table of a multipart record.
        let tables = (self.parts - self.records) * size_of::<u32>();
        let bytes = target_bytes.min(limits.envelope.max_payload_bytes);
        Fill {
            records: self.records + more.max(1),
            bytes: bytes + tables,
            scheduled: self.scheduled == Some(true),
        }
    }

    /// What fills the next request if its records are like these. Its metadata
    /// starts at `fixed` bytes.
    pub(super) fn next_full_at(
        &self,
        limits: DataLimits,
        target_bytes: usize,
        cap: usize,
        fixed: usize,
    ) -> Fill {
        let fit = |used: usize, limit: usize| limit / used.div_ceil(self.records);
        let metadata = limits.envelope.max_metadata_bytes - fixed;
        Fill {
            records: cap
                .min(fit(self.parts, limits.max_parts))
                .min(fit(self.metadata - fixed, metadata)),
            bytes: target_bytes,
            scheduled: self.scheduled == Some(true),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ozzy_proto::EnvelopeLimits;

    /// (records, bytes, full) of one walk over immediate `shapes`.
    fn collect(
        shapes: impl Iterator<Item = (usize, usize)>,
        limits: DataLimits,
        target_bytes: usize,
        cap: usize,
        fixed: usize,
    ) -> Result<(usize, usize, bool), Error> {
        let mut selection = Selection::new(fixed);
        selection.extend(immediate(shapes), limits, target_bytes, cap)?;
        Ok((selection.records, selection.bytes, selection.full))
    }

    fn immediate(
        shapes: impl Iterator<Item = (usize, usize)>,
    ) -> impl Iterator<Item = (usize, usize, bool)> {
        shapes.map(|(bytes, parts)| (bytes, parts, false))
    }

    fn limits() -> DataLimits {
        DataLimits {
            max_records: 8,
            max_parts: 8,
            max_record_bytes: 1024,
            envelope: EnvelopeLimits {
                max_metadata_bytes: 1024,
                max_payload_bytes: 4096,
            },
        }
    }

    #[test]
    fn target_preserves_large_singleton_but_hard_limits_still_bound_it() {
        let shapes = [(512, 1), (16, 1)];
        let selected = collect(shapes.into_iter(), limits(), 128, 8, 100).unwrap();
        assert_eq!(selected, (1, 512, true));
        let mut hard = limits();
        hard.max_record_bytes = 511;
        assert!(collect(shapes.into_iter(), hard, 128, 8, 100).is_err());
    }

    #[test]
    fn empty_parts_charge_descriptors_and_part_limits() {
        let selected = collect([(0, 4), (0, 5)].into_iter(), limits(), 128, 8, 100).unwrap();
        assert_eq!(selected, (1, 0, true));
        let mut bounds = limits();
        bounds.envelope.max_metadata_bytes = 135;
        assert!(collect([(0, 4)].into_iter(), bounds, 128, 8, 100).is_err());
    }

    #[test]
    fn sparse_batch_is_ready_and_renegotiated_oversize_is_rejected_when_first() {
        let selected = collect([(16, 1)].into_iter(), limits(), 128, 8, 100).unwrap();
        assert_eq!(selected, (1, 16, false));
        let selected = collect([(16, 1), (1025, 1)].into_iter(), limits(), 4096, 8, 100).unwrap();
        assert_eq!(selected.0, 1);
        assert!(collect([(1025, 1)].into_iter(), limits(), 4096, 8, 100).is_err());
    }

    #[test]
    fn resumed_selection_matches_one_walk_over_the_same_records() {
        let shapes = [(100, 1), (40, 2), (0, 3), (200, 1), (16, 1)];
        for target in [64, 300, 4096] {
            let whole = collect(shapes.into_iter(), limits(), target, 8, 100).unwrap();
            // Records arrive one at a time; each pass sizes only new ones.
            let mut resumed = Selection::new(100);
            for arrived in 1..=shapes.len() {
                if resumed.full {
                    break;
                }
                let new = shapes[resumed.records..arrived].iter().copied();
                resumed.extend(immediate(new), limits(), target, 8).unwrap();
            }
            assert_eq!((resumed.records, resumed.bytes, resumed.full), whole);
        }
    }

    #[test]
    fn a_partial_selection_tells_what_fills_it() {
        let full_at = |shape, count, limits: DataLimits| {
            let mut selection = Selection::new(0);
            let shapes = std::iter::repeat_n(shape, count);
            selection.extend(shapes, limits, 128, 8).unwrap();
            assert!(!selection.full);
            let fill = selection.full_at(limits, 128, 8);
            (fill.records, fill.bytes)
        };
        assert_eq!(full_at((16, 1, false), 3, limits()), (8, 128));
        // Two records of three parts leave room for two parts. Admission charges
        // their six lengths; those of one part have none, so count four.
        let parts = full_at((16, 3, false), 2, limits());
        assert_eq!(parts, (3, 128 + 4 * 4));
        // Each record takes 24 bytes of metadata.
        let mut small = limits();
        small.envelope.max_metadata_bytes = 24 * 5 + 1;
        assert_eq!(full_at((16, 1, false), 2, small), (5, 128));
    }

    #[test]
    fn a_request_tells_how_many_records_like_its_own_fill_the_next() {
        let like = |shape, count, limits: DataLimits| {
            let mut selection = Selection::new(100);
            let shapes = std::iter::repeat_n(shape, count);
            selection.extend(shapes, limits, 128, 8).unwrap();
            selection.next_full_at(limits, 128, 8, 100).records
        };
        assert_eq!(like((16, 1, false), 1, limits()), 8);
        // Eight parts hold two records of three, whether or not it was full.
        assert_eq!(like((16, 3, false), 1, limits()), 2);
        assert_eq!(like((16, 3, false), 3, limits()), 2);
        // Each record takes 24 bytes of metadata.
        let mut small = limits();
        small.envelope.max_metadata_bytes = 100 + 24 * 5 + 1;
        assert_eq!(like((16, 1, false), 2, small), 5);
    }

    #[test]
    fn scheduled_records_never_share_a_request_with_immediate_ones() {
        let shapes = [(16, 1, true), (16, 1, true), (16, 1, false)];
        let mut selection = Selection::new(100);
        selection
            .extend(shapes.into_iter(), limits(), 4096, 8)
            .unwrap();
        assert_eq!(
            (selection.records, selection.full, selection.scheduled),
            (2, true, Some(true))
        );
        // Each due time takes metadata room: room for one 24-byte
        // descriptor and its due time.
        let mut bounds = limits();
        bounds.envelope.max_metadata_bytes = 100 + 24 + 8 + 31;
        let mut selection = Selection::new(100);
        selection
            .extend(shapes.into_iter(), bounds, 4096, 8)
            .unwrap();
        assert_eq!(selection.records, 1);
    }
}
