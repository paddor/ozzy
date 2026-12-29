//! Byte and record limits derived from the run: segments, external polls, and
//! writer and reader envelopes.

use super::{Config, sdk_batch_target};
use ozzy_proto::{EnvelopeLimits, append::DataLimits};

impl Config {
    pub(in super::super) fn segment_bytes(&self) -> usize {
        self.args.segment_mib * 1024 * 1024
    }

    /// Payload bytes one external cluster poll may return: 32 MiB, or one
    /// larger storage group of 4096 records or prepared operation. Cached
    /// references were measured with this poll size.
    fn cluster_poll_bytes(&self) -> usize {
        let storage_group = (4096 * (self.args.record_bytes + 100) + 1024)
            .min(self.args.segment_decoded_mib * 1024 * 1024);
        (32 * 1024 * 1024)
            .max(self.operation.max_body_bytes + 1024)
            .max(storage_group)
    }

    /// Preserve the live reader byte window while APPEND payload sizes vary.
    pub(in super::super) fn live_queue_messages(&self) -> usize {
        ozzy_bench::native::reader_queue_messages(self.reader_limits().envelope.max_payload_bytes)
    }

    /// Independent reader subscriptions per partition, shared over broker links
    /// in the production adapter.
    pub(in super::super) fn reader_slots(&self) -> usize {
        self.partitions() * self.args.readers_per_partition
    }

    pub(in super::super) fn partitions(&self) -> usize {
        self.args.native.partitions.unwrap_or(16) as usize
    }

    pub(in super::super) fn reader_records(&self) -> usize {
        let records = self
            .args
            .reader_records
            .min(self.args.reader_payload_mib * 1024 * 1024 / self.args.record_bytes);
        if let Some(native) = &self.native {
            return records
                .min(2048)
                .min(self.operation.max_records)
                .min(self.operation.max_payload_bytes / self.args.record_bytes)
                .min(native.append_payload_bytes() / self.args.record_bytes);
        }
        if self.args.system.brokers() == 3 {
            records
                .min(self.operation.max_records)
                .min(self.cluster_poll_bytes() / self.args.record_bytes)
        } else {
            records
        }
    }

    pub(in super::super) fn reader_limits(&self) -> DataLimits {
        self.limits(self.reader_records())
    }

    pub(in super::super) fn writer_limits(&self) -> DataLimits {
        let mut limits = self.limits(
            (if self.args.writer_batch_records == 0 {
                self.args.request_records
            } else {
                self.args.writer_batch_records as usize
            })
            .min(self.args.request_records)
            .min(ozzy_runtime::replicated::MAX_APPEND_RECORDS)
            .min(self.operation.max_records),
        );
        limits.envelope.max_payload_bytes = limits
            .envelope
            .max_payload_bytes
            .min(sdk_batch_target(&self.args))
            .min(self.operation.max_payload_bytes);
        limits
    }

    pub(in super::super) fn limits(&self, records: usize) -> DataLimits {
        DataLimits {
            max_record_bytes: if self.native.is_some() {
                self.args.record_bytes
            } else {
                1024 * 1024
            },
            envelope: EnvelopeLimits {
                max_metadata_bytes: 512 + 28 * records,
                max_payload_bytes: (self.args.record_bytes * records).min(
                    self.native.as_ref().map_or(
                        usize::MAX,
                        super::super::native::Settings::append_payload_bytes,
                    ),
                ),
            },
            max_records: records,
            max_parts: records,
        }
    }
}
