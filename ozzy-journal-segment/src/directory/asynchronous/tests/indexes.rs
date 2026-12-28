use super::*;
mod cooperation;
mod dense;
use crate::{
    IndexBuildError, IndexBuildLimits, IndexLimits, IndexSource, IndexedReadError, SegmentIndex,
    reader::asynchronous::ExtentReader, scan_segment, segment_index_name,
};
use ozzy_journal::operation::{
    Append, AppendBatch, AppendRecord, Carry, HeldPosition, OperationBody, ReleaseKey, Schedule,
    encode_operation_body,
};
use ozzy_proto::{
    MessageId, Offset, OperationId, OwnerEpoch, PartitionIncarnation, ProducerEpoch, ProducerId,
    ProducerSequence,
};

pub(super) fn build_limits() -> IndexBuildLimits {
    IndexBuildLimits {
        max_entry_buffer_bytes: 256,
        max_merge_fan_in: 2,
        max_run_files: 16,
        file: IndexLimits {
            max_file_bytes: 65536,
            max_batch_entries: 64,
            max_message_entries: 64,
            max_operation_entries: 64,
            max_schedule_entries: 64,
        },
        max_resident_bytes: 0,
    }
}
pub(super) fn partition() -> PartitionIncarnation {
    PartitionIncarnation::from_bytes([0x20; 16])
}
pub(super) fn append_body(number: u8) -> Vec<u8> {
    encode_operation_body(
        &OperationBody::Append(Append {
            batches: vec![AppendBatch {
                partition: partition(),
                owner_epoch: OwnerEpoch::new(1),
                producer_id: ProducerId::from_bytes([0x30; 16]),
                producer_epoch: ProducerEpoch::INITIAL,
                first_sequence: ProducerSequence::new(u64::from(number)),
                first_offset: Offset::new(u64::from(number)),
                append_timestamp_millis: 100,
                records: vec![AppendRecord {
                    encoding: ozzy_proto::data::Encoding::Raw,
                    message_id: MessageId::from_bytes([0x40 + number % 2; 16]),
                    parts: vec![b"payload".as_slice()].into(),
                }]
                .into(),
            }],
        }),
        OperationLimits::default(),
    )
    .unwrap()
}

/// Two records at `first` and `first + 1`, packed into one LZ4 block as the
/// SDK sends them.
pub(super) fn packed_append_body(first: u8) -> Vec<u8> {
    use ozzy_journal::operation::{AppendPackResult, AppendPackScratch, pack_append_payload};
    let mut body = encode_operation_body(
        &OperationBody::Append(Append {
            batches: vec![AppendBatch {
                partition: partition(),
                owner_epoch: OwnerEpoch::new(1),
                producer_id: ProducerId::from_bytes([0x30; 16]),
                producer_epoch: ProducerEpoch::INITIAL,
                first_sequence: ProducerSequence::new(u64::from(first)),
                first_offset: Offset::new(u64::from(first)),
                append_timestamp_millis: 100,
                records: (0..2)
                    .map(|index| AppendRecord {
                        encoding: ozzy_proto::data::Encoding::Raw,
                        message_id: MessageId::from_bytes([0x40 + first + index; 16]),
                        parts: vec![&[7; 2048][..]].into(),
                    })
                    .collect::<Vec<_>>()
                    .into(),
            }],
        }),
        OperationLimits::default(),
    )
    .unwrap();
    let packed = pack_append_payload(
        &mut body,
        OperationLimits::default(),
        &mut AppendPackScratch::new(8192),
    );
    assert!(matches!(packed, Ok(AppendPackResult::Packed { .. })));
    body
}

pub(super) async fn populate(journal: &mut Journal) {
    populate_encoded(journal, BodyEncoding::Raw).await;
}

async fn populate_encoded(journal: &mut Journal, encoding: BodyEncoding) {
    for number in 0..6 {
        let body = append_body(number);
        let template = operation(journal);
        let op = CanonicalOperation {
            kind: OperationKind::Append,
            body: &body,
            ..template
        };
        journal.append(&[op], encoding).await.unwrap();
    }
    append_confirmed(journal).await;
    journal.roll_active(32768, 4).await.unwrap();
}

fn check_index(index: &SegmentIndex) {
    assert_eq!(index.batch_count(), 6);
    assert_eq!(index.message_count(), 6);
    assert_eq!(index.operation_count(), 1);
    assert_eq!(index.location_count(), 7);
    for number in 1..=7 {
        assert_eq!(
            index.find_operation_number(number).unwrap().op_number,
            number
        );
    }
    for number in 0..6 {
        let entry = index.find_offset(partition(), Offset::new(number)).unwrap();
        assert_eq!(entry.location.operation.op_number, number + 1);
    }
    // Repeated message IDs remain ordered by their first offset across runs.
    assert_eq!(
        index
            .find_message(partition(), MessageId::from_bytes([0x41; 16]))
            .unwrap()
            .offset,
        Offset::new(1)
    );
    assert_eq!(
        index
            .find_operation(OperationId::from_bytes([1; 16]), u64::MAX)
            .unwrap()
            .location
            .op_number,
        7
    );
}

#[tokio::test]
async fn async_multi_pass_index_is_byte_identical_to_one_pass_encoding() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("group");
    let (pool, mut clients) = ozzy_io_pool::Pool::new(ozzy_io_pool::Config {
        threads: 1,
        max_inflight: 1,
        handles: 32,
        limits: io_limits(),
    })
    .unwrap();
    let mut journal = Journal::format(
        path,
        Local::new(clients.remove(0)),
        spec(CommitMode::External),
        JournalGeneration(1),
        limits(),
    )
    .await
    .unwrap();
    populate(&mut journal).await;
    let index = journal.build_sealed_index(1, build_limits()).await.unwrap();
    check_index(&index);
    assert_eq!(
        journal
            .build_sealed_index(1, build_limits())
            .await
            .unwrap()
            .as_bytes(),
        index.as_bytes()
    );
    let source = index.source();
    let published = journal
        .root()
        .join("indexes")
        .join(segment_index_name(source));
    assert_eq!(std::fs::read(published).unwrap(), index.as_bytes());
    check_snapshot(&mut journal).await;
    let reference = journal.manifest.segments[0];
    let image = journal.segment_image(reference).await.unwrap();
    drop(journal);
    pool.shutdown().await;
    assert_eq!(
        index.as_bytes(),
        one_pass(&image, reference, source, build_limits())
    );
}

/// Entries derived per operation, sorted and encoded in one pass: the oracle
/// for a multi-pass build of the same segment.
fn one_pass(
    image: &[u8],
    reference: SegmentReference,
    source: IndexSource,
    build: IndexBuildLimits,
) -> Vec<u8> {
    let scan = scan_segment(
        image,
        reference.first_group_number,
        reference.first_chain,
        limits().decode,
    )
    .unwrap();
    let mut entries = crate::IndexEntries::default();
    for operation in scan.groups.iter().flat_map(|group| &group.operations) {
        let derived =
            crate::derive_index_entries(&scan.header, operation, limits().operations).unwrap();
        entries.partition = entries.partition.or(derived.partition);
        entries.batches.extend(derived.batches);
        entries.messages.extend(derived.messages);
        entries.operations.extend(derived.operation);
        entries.locations.push(derived.location);
        entries.schedules.extend(derived.schedules);
    }
    let expected =
        crate::SegmentIndexImage::new(source, build.max_entry_buffer_bytes as u64, entries)
            .unwrap();
    crate::encode_segment_index(&expected, build.file).unwrap()
}

/// Two scheduled records: the first due later for later schedules, the
/// second already due.
pub(super) fn schedule_body(number: u8) -> Vec<u8> {
    encode_operation_body(
        &OperationBody::Schedule(Schedule {
            batch: AppendBatch {
                partition: partition(),
                owner_epoch: OwnerEpoch::new(1),
                producer_id: ProducerId::from_bytes([0x30; 16]),
                producer_epoch: ProducerEpoch::INITIAL,
                first_sequence: ProducerSequence::new(u64::from(number) * 2),
                first_offset: Offset::ZERO,
                append_timestamp_millis: 100 + u64::from(number),
                records: (0..2)
                    .map(|index| AppendRecord {
                        encoding: ozzy_proto::data::Encoding::Raw,
                        message_id: MessageId::from_bytes([0x50 + number * 2 + index; 16]),
                        parts: vec![b"payload".as_slice()].into(),
                    })
                    .collect::<Vec<_>>()
                    .into(),
            },
            first_schedule: u64::from(number) * 2,
            due_millis: vec![1_000 - u64::from(number) * 10, 0],
        }),
        OperationLimits::default(),
    )
    .unwrap()
}

/// The first record of the first and third schedules, copied forward at
/// time 500. The first keeps a key equal to its original's.
pub(super) fn carry_body() -> Vec<u8> {
    let records = [(0_u8, 1_000, 0), (2, 980, 4)];
    encode_operation_body(
        &OperationBody::Carry(Carry {
            batch: AppendBatch {
                partition: partition(),
                owner_epoch: OwnerEpoch::new(1),
                producer_id: ProducerId::from_bytes([0; 16]),
                producer_epoch: ProducerEpoch::new(0),
                first_sequence: ProducerSequence::ZERO,
                first_offset: Offset::ZERO,
                append_timestamp_millis: 500,
                records: records
                    .iter()
                    .map(|(number, _, _)| AppendRecord {
                        encoding: ozzy_proto::data::Encoding::Raw,
                        message_id: MessageId::from_bytes([0x50 + number * 2; 16]),
                        parts: vec![b"payload".as_slice()].into(),
                    })
                    .collect::<Vec<_>>()
                    .into(),
            },
            from: HeldPosition::default(),
            through: HeldPosition {
                operation: 4,
                index: 0,
            },
            keys: records
                .iter()
                .map(|&(_, millis, schedule)| ReleaseKey { millis, schedule })
                .collect(),
        }),
        OperationLimits::default(),
    )
    .unwrap()
}

#[tokio::test]
async fn async_multi_pass_index_sorts_scheduled_records_by_release_key() {
    let root = tempfile::tempdir().unwrap();
    let (pool, mut clients) = ozzy_io_pool::Pool::new(ozzy_io_pool::Config {
        threads: 1,
        max_inflight: 1,
        handles: 32,
        limits: io_limits(),
    })
    .unwrap();
    let mut journal = Journal::format(
        root.path().join("group"),
        Local::new(clients.remove(0)),
        spec(CommitMode::External),
        JournalGeneration(1),
        limits(),
    )
    .await
    .unwrap();
    for number in 0..5 {
        let body = schedule_body(number);
        let op = CanonicalOperation {
            kind: OperationKind::Schedule,
            body: &body,
            ..operation(&journal)
        };
        journal.append(&[op], BodyEncoding::Raw).await.unwrap();
    }
    let body = carry_body();
    let op = CanonicalOperation {
        kind: OperationKind::Carry,
        body: &body,
        ..operation(&journal)
    };
    journal.append(&[op], BodyEncoding::Raw).await.unwrap();
    append_confirmed(&mut journal).await;
    journal.roll_active(32768, 4).await.unwrap();
    // The entry buffer holds a few rows, so they sort across many runs. A
    // carried copy sorts after its original by position.
    let index = journal.build_sealed_index(1, build_limits()).await.unwrap();
    let rows: Vec<_> = index
        .view()
        .schedules_after(partition(), None)
        .map(|row| {
            (
                row.key.millis,
                row.key.schedule,
                row.record.operation,
                row.record.index,
            )
        })
        .collect();
    let mut expected: Vec<_> = (0..5_u64)
        .flat_map(|number| {
            [
                (1_000 - number * 10, number * 2, number + 1, 0),
                (100 + number, number * 2 + 1, number + 1, 1),
            ]
        })
        .chain([(1_000, 0, 6, 0), (980, 4, 6, 1)])
        .collect();
    expected.sort_unstable();
    assert_eq!(rows, expected);
    let bytes = ozzy_journal::operation::encoded_record_bytes(
        ozzy_proto::data::Encoding::Raw,
        [b"payload".as_slice()],
    );
    assert!(
        index
            .view()
            .schedules_after(partition(), None)
            .all(|row| row.record.bytes as usize == bytes)
    );
    assert_eq!(index.batch_count(), 0);
    let source = index.source();
    let reference = journal.manifest.segments[0];
    let image = journal.segment_image(reference).await.unwrap();
    drop(journal);
    pool.shutdown().await;
    assert_eq!(
        index.as_bytes(),
        one_pass(&image, reference, source, build_limits())
    );
}

async fn check_snapshot(journal: &mut Journal) {
    let snapshot = journal
        .build_index_snapshot(crate::JournalIndexBoundary::Accepted, build_limits())
        .await
        .unwrap();
    let (record, _) = steps::read_offset(&snapshot, partition(), Offset::new(1))
        .await
        .unwrap();
    assert_eq!(record.parts[0], b"payload"[..]);
    assert_eq!(record.producer_sequence, ProducerSequence::new(1));
    assert_eq!(
        snapshot
            .read_range(
                partition(),
                Offset::new(0),
                Offset::new(6),
                ozzy_journal::ReadLimits {
                    max_records: 6,
                    max_bytes: 100,
                }
            )
            .await
            .unwrap()
            .len(),
        6
    );
    assert_eq!(
        snapshot
            .find_operation(OperationId::from_bytes([1; 16]))
            .await
            .unwrap()
            .unwrap()
            .entry
            .location
            .op_number,
        7
    );
}

async fn retire_first_segment(journal: &mut Journal) {
    let mut next = journal.next_manifest().unwrap();
    next.accepted = journal.accepted_position().unwrap();
    next.committed = next.accepted;
    journal.install_metadata(next).await.unwrap().unwrap();
    let id = ozzy_proto::CheckpointId::from_bytes([0x55; 16]);
    let schema = Digest::from_bytes([0x56; 32]);
    let files = steps::write_checkpoint(journal, id, schema, 8, b"checkpoint")
        .await
        .unwrap();
    steps::select_checkpoint(journal, &files).await.unwrap();
    let floors = crate::RetentionFloors::new(vec![(partition(), Offset::new(6))]).unwrap();
    let budget = crate::RetirementBudget {
        max_segments: 1,
        max_read_bytes: 32768,
    };
    steps::retire(journal, &floors, budget).await.unwrap();
}

async fn read_third(
    snapshot: &crate::JournalIndexSnapshot,
) -> Result<(crate::IndexedRecord, LogPosition), crate::JournalIndexError> {
    steps::read_offset(snapshot, partition(), Offset::new(3)).await
}

#[test]
fn indexed_readers_validate_selectors_and_remain_readable_after_retirement() {
    for encoding in [
        BodyEncoding::Raw,
        BodyEncoding::Lz4 {
            min_savings_bytes: 0,
        },
    ]
    .into_iter()
    .filter(|encoding| encoding.is_supported())
    {
        let (mut controller, mut journal) = empty_journal();
        drive(&mut controller, populate_encoded(&mut journal, encoding));
        let index = drive(
            &mut controller,
            journal.build_sealed_index(1, build_limits()),
        )
        .unwrap();
        let snapshot = drive(
            &mut controller,
            journal.build_index_snapshot(crate::JournalIndexBoundary::Accepted, build_limits()),
        )
        .unwrap();
        let captured = snapshot.clone();
        let entry = index.find_offset(partition(), Offset::new(3)).unwrap();
        let record = drive(&mut controller, read_third(&captured)).unwrap();
        assert_eq!(record.0.parts[0], b"payload"[..]);
        // The reader under every snapshot read rechecks what an index selects.
        let select = |source| ExtentReader {
            access: &journal.access,
            path: journal.root().join("segments/1.log"),
            source,
            decode: journal.limits.decode,
            operations: journal.limits.operations,
            chunk: journal.limits.io.chunk_bytes,
        };
        let selected = drive(&mut controller, select(index.source()).records(&[entry]));
        assert_eq!(selected.unwrap(), std::slice::from_ref(&record.0));
        let mut wrong = entry;
        wrong.location.record_index = 20;
        assert!(matches!(
            drive(&mut controller, select(index.source()).records(&[wrong])),
            Err(IndexedReadError::InvalidSelector)
        ));
        let mut wrong_source = index.source();
        wrong_source.group_id = ozzy_proto::GroupId::from_bytes([0xee; 16]);
        assert!(matches!(
            drive(&mut controller, select(wrong_source).records(&[entry])),
            Err(IndexedReadError::SourceMismatch)
        ));
        drive(&mut controller, retire_first_segment(&mut journal));
        assert_eq!(
            drive(&mut controller, journal.reclaim_unreferenced_segments(1))
                .unwrap()
                .pinned_segment_ids,
            [1]
        );
        assert_eq!(
            drive(&mut controller, read_third(&captured)).unwrap(),
            record
        );
        drop(captured);
        assert_eq!(
            drive(&mut controller, journal.reclaim_unreferenced_segments(1))
                .unwrap()
                .pinned_segment_ids,
            [1]
        );
        assert_eq!(
            drive(&mut controller, read_third(&snapshot)).unwrap(),
            record
        );
        let file = drive(
            &mut controller,
            journal.access.open(
                journal.root().join("segments/1.log"),
                ozzy_io::OpenMode::ReadWrite,
                false,
                false,
            ),
        )
        .unwrap();
        drive(
            &mut controller,
            journal.access.write_all(
                &file,
                entry.location.operation.entry_offset + crate::ENTRY_HEADER_BYTES as u64,
                &[99],
            ),
        )
        .unwrap();
        assert!(matches!(
            drive(&mut controller, read_third(&snapshot)),
            Err(crate::JournalIndexError::Read(IndexedReadError::Codec(_)))
        ));
        drop(snapshot);
        assert_eq!(
            drive(&mut controller, journal.reclaim_unreferenced_segments(1))
                .unwrap()
                .removed_segment_ids,
            [1]
        );
    }
}

fn sealed_image() -> Image {
    let (mut controller, io) = setup(baseline());
    let mut journal = drive(&mut controller, open(io, 2)).unwrap();
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    drop(journal);
    controller.crash(true).unwrap().0
}

async fn corrupt_index(journal: &Journal, source: IndexSource) {
    let file = journal
        .access
        .open(
            journal
                .root()
                .join("indexes")
                .join(segment_index_name(source)),
            ozzy_io::OpenMode::ReadWrite,
            false,
            false,
        )
        .await
        .unwrap();
    journal.access.write_all(&file, 0, &[99]).await.unwrap();
    journal.access.sync(&file).await.unwrap();
}

#[test]
fn a_corrupt_index_is_replaced_only_after_its_segment_validates() {
    let (mut controller, io) = setup(sealed_image());
    let mut journal = drive(&mut controller, open(io.clone(), 3)).unwrap();
    let original = drive(
        &mut controller,
        journal.build_sealed_index(1, build_limits()),
    )
    .unwrap();
    let path = journal
        .root()
        .join("indexes")
        .join(segment_index_name(original.source()));
    // Index files are not synced, so a build replaces one a crash tore.
    drive(&mut controller, corrupt_index(&journal, original.source()));
    let rebuilt = drive(
        &mut controller,
        journal.build_sealed_index(1, build_limits()),
    )
    .unwrap();
    assert_eq!(rebuilt.as_bytes(), original.as_bytes());
    drive(&mut controller, corrupt_index(&journal, original.source()));
    let corrupt = controller.image().bytes(&path, true).unwrap().to_vec();
    let file = drive(
        &mut controller,
        journal.access.open(
            journal.root().join("segments/1.log"),
            ozzy_io::OpenMode::ReadWrite,
            false,
            false,
        ),
    )
    .unwrap();
    drive(
        &mut controller,
        journal
            .access
            .write_all(&file, crate::SEGMENT_HEADER_BYTES as u64, &[99]),
    )
    .unwrap();
    // A damaged segment leaves the derived file as it found it.
    let built = drive(
        &mut controller,
        journal.build_sealed_index(1, build_limits()),
    );
    assert!(built.is_err());
    assert_eq!(controller.image().bytes(&path, false).unwrap(), corrupt);
}

#[test]
fn sort_and_workspace_limits_bound_failed_builds_without_touching_history() {
    for workspace_limit in [false, true] {
        let (mut controller, io) = setup(Image::default());
        let mut journal = drive(
            &mut controller,
            Journal::format(
                "/group".into(),
                io,
                spec(CommitMode::External),
                JournalGeneration(1),
                limits(),
            ),
        )
        .unwrap();
        drive(&mut controller, populate(&mut journal));
        let before = journal.committed_position().unwrap();
        let mut limits = build_limits();
        if workspace_limit {
            journal.limits.directory_entries = 2;
        } else {
            limits.max_run_files = 1;
        }
        let error = drive(&mut controller, journal.build_sealed_index(1, limits)).unwrap_err();
        assert!(matches!(
            error,
            DirectoryError::Index(IndexBuildError::RunLimitExceeded(_))
        ));
        assert_eq!(journal.manifest.committed, before);
        // The failed build removed its staging workspace.
        let workspace = journal.root().join("staging/index-1-0-0");
        assert!(!controller.image().exists(&workspace, false));
    }
}

#[test]
fn a_dense_segment_indexes_within_a_small_workspace() {
    const RECORDS: u8 = 48;
    let (mut controller, io) = setup(Image::default());
    let capacity = 256 * 1024;
    let format = Format {
        first_segment: SegmentHeader::new(identity().group_id, 1, None, Digest::ZERO, capacity)
            .unwrap(),
        ..spec(CommitMode::External)
    };
    let mut roomy = limits();
    roomy.io.max_segment_bytes = capacity;
    let mut journal = drive(
        &mut controller,
        Journal::format("/group".into(), io, format, JournalGeneration(1), roomy),
    )
    .unwrap();
    drive(&mut controller, async {
        for number in 0..RECORDS {
            let body = append_body(number);
            let template = operation(&journal);
            let op = CanonicalOperation {
                kind: OperationKind::Append,
                body: &body,
                ..template
            };
            journal.append(&[op], BodyEncoding::Raw).await.unwrap();
        }
        append_confirmed(&mut journal).await;
        journal.roll_active(32768, 4).await.unwrap();
    });
    // The small entry buffer writes a message run per two records.
    journal.limits.directory_entries = 32;
    let index = drive(
        &mut controller,
        journal.build_sealed_index(1, build_limits()),
    )
    .unwrap();
    assert_eq!(index.batch_count(), usize::from(RECORDS));
    assert_eq!(index.message_count(), usize::from(RECORDS));
    for number in 0..u64::from(RECORDS) {
        let entry = index.find_offset(partition(), Offset::new(number)).unwrap();
        assert_eq!(entry.location.operation.op_number, number + 1);
    }
}

#[test]
fn index_publication_crash_cuts_rebuild_or_reuse_without_changing_history() {
    let image = sealed_image();
    for immediate in [false, true] {
        let mut finished = false;
        for cut in 0..400 {
            let (mut controller, io) = setup(image.clone());
            let mut journal = drive(&mut controller, open(io, 3)).unwrap();
            let done = {
                let mut future = std::pin::pin!(journal.build_sealed_index(1, build_limits()));
                let mut done = false;
                for _ in 0..cut {
                    if let Poll::Ready(result) = poll(future.as_mut()) {
                        result.unwrap();
                        done = true;
                        break;
                    }
                    let (id, stage) = controller.jobs()[0];
                    match stage {
                        Stage::Queued => {
                            controller.execute(id, Effect::Normal).unwrap();
                            if immediate {
                                controller.deliver(id).unwrap();
                            }
                        }
                        Stage::Executed => controller.deliver(id).unwrap(),
                    }
                }
                done
            };
            drop(journal);
            let (mut controller, io) = setup(controller.crash(true).unwrap().0);
            let mut journal = drive(&mut controller, open(io, 4)).unwrap();
            assert_eq!(journal.accepted_position().unwrap().op_number, 1);
            let index = drive(
                &mut controller,
                journal.build_sealed_index(1, build_limits()),
            )
            .unwrap();
            assert_eq!(index.operation_count(), 1);
            assert_eq!(
                index
                    .find_operation(OperationId::from_bytes([1; 16]), u64::MAX)
                    .unwrap()
                    .location
                    .op_number,
                1
            );
            if done {
                finished = true;
                break;
            }
        }
        assert!(finished);
    }
}
