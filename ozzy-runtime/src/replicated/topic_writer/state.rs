//! Placement and lifecycle shared by topic adapters, without socket ownership.

use super::{
    Partition, PendingRecord, RecordInput, TopicSelection, TopicWriterError, WriterError,
    keyed_index,
};

/// Keyless placement. Records stay on one partition until one batch target
/// of keyless bytes went there, then move to the next. Load thus forms full
/// APPENDs; rotating at every formed APPEND sends one small APPEND per
/// partition visit when many partitions have nothing in flight.
#[derive(Clone, Copy)]
struct Sticky {
    index: usize,
    bytes: usize,
}

impl Sticky {
    fn select(&mut self, partitions: usize, target_bytes: usize) -> usize {
        if self.bytes >= target_bytes {
            self.index = (self.index + 1) % partitions;
            self.bytes = 0;
        }
        self.index
    }

    fn routed(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

pub(super) struct Partitions {
    pub(super) entries: Vec<Partition>,
    seed: u64,
    sticky: Sticky,
}

impl Partitions {
    pub(super) fn new(entries: Vec<Partition>, seed: u64) -> Self {
        Self {
            entries,
            seed,
            sticky: Sticky { index: 0, bytes: 0 },
        }
    }

    pub(super) fn try_clone(&self) -> Result<Self, TopicWriterError> {
        let entries = self
            .entries
            .iter()
            .map(|partition| {
                Ok(Partition {
                    number: partition.number,
                    target: partition.target,
                    writer: partition.writer.try_clone()?,
                })
            })
            .collect::<Result<Vec<_>, TopicWriterError>>()?;
        Ok(Self {
            entries,
            seed: self.seed,
            sticky: self.sticky,
        })
    }

    fn select(&mut self, selection: TopicSelection<'_>) -> Result<usize, TopicWriterError> {
        Ok(match selection {
            TopicSelection::Key(key) => keyed_index(key, self.seed, self.entries.len()),
            TopicSelection::Keyless => {
                let target = self.entries[self.sticky.index].writer.batch_target_bytes();
                self.sticky.select(self.entries.len(), target)
            }
            TopicSelection::Partition(partition) => usize::try_from(partition)
                .ok()
                .filter(|&index| index < self.entries.len())
                .ok_or(TopicWriterError::UnknownPartition { partition })?,
        })
    }

    pub(super) async fn send(
        &mut self,
        record: &mut RecordInput,
        selection: TopicSelection<'_>,
    ) -> Result<(u32, PendingRecord), TopicWriterError> {
        let index = self.select(selection)?;
        let keyless = matches!(selection, TopicSelection::Keyless)
            .then(|| record.parts().map(<[u8]>::len).sum::<usize>());
        let partition = &mut self.entries[index];
        let pending = partition
            .writer
            .send_input(record)
            .await
            .map_err(|source| TopicWriterError::Send {
                partition: partition.target,
                source,
            })?;
        let number = partition.number;
        if let Some(bytes) = keyless {
            self.sticky.routed(bytes);
        }
        Ok((number, pending))
    }

    pub(super) fn flush(
        &self,
    ) -> impl std::future::Future<Output = Result<(), WriterError>> + Send + 'static + use<> {
        let waits = self
            .entries
            .iter()
            .map(|partition| partition.writer.flush())
            .collect::<Vec<_>>();
        async move {
            for result in futures::future::join_all(waits).await {
                result?;
            }
            Ok(())
        }
    }

    pub(super) async fn close(self) -> Result<(), WriterError> {
        futures::future::join_all(
            self.entries
                .into_iter()
                .map(|partition| partition.writer.close()),
        )
        .await
        .into_iter()
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::Sticky;

    #[test]
    fn keyless_records_rotate_after_one_batch_target_per_handle() {
        let mut first = Sticky { index: 0, bytes: 0 };
        assert_eq!(first.select(3, 10), 0);
        first.routed(6);
        let mut second = first;
        assert_eq!(first.select(3, 10), 0);
        first.routed(6);
        assert_eq!(first.select(3, 10), 1);
        // A clone counts its own records.
        assert_eq!(second.select(3, 10), 0);
        second.routed(4);
        assert_eq!(second.select(3, 10), 1);
        // A record above the target moves the next one on.
        first.routed(25);
        assert_eq!(first.select(3, 10), 2);
        first.routed(10);
        assert_eq!(first.select(3, 10), 0);
    }
}
