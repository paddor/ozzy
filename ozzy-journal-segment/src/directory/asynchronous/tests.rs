use super::*;
mod canonical;
mod check;
mod checkpoints;
mod cooperation;
mod evidence;
mod expansion;
mod history;
mod indexes;
mod lifecycle;
mod metadata_cleanup;
mod orphans;
mod pack;
mod partition_read;
mod pipeline;
mod prepared_roll;
mod recovery;
mod repair;
mod retention;
mod search;
mod snapshots;
mod spare;
mod stage;
mod steps;
mod suffix;
mod unselected;
mod validation;
use crate::{
    Digest, OperationKind, SegmentWriteMode,
    test_io::{drive, drive_with, poll},
};
use ozzy_io::simulation::{self, Controller, Effect, Image, ImageLimits, Stage};
use ozzy_io::{Class, Local, Operation, Quota, WriteBuffer};
use ozzy_journal::progress::JournalGeneration;
use ozzy_proto::{GroupId, NodeId, StoreId, VolumeId};
use std::{
    io,
    path::{Path, PathBuf},
    task::Poll,
};

fn limits() -> Limits {
    Limits {
        metadata: MetadataLimits {
            max_manifest_bytes: 256 * 1024,
            max_segments: 16,
        },
        decode: DecodeLimits::default(),
        operations: OperationLimits::default(),
        checkpoint: CheckpointLimits {
            max_manifest_bytes: 64 * 1024,
            max_chunks: 64,
            max_chunk_bytes: 4096,
            max_state_bytes: 256 * 1024,
        },
        io: SegmentOptions {
            max_segment_bytes: 32768,
            chunk_bytes: 4096,
            direct: false,
            write_mode: SegmentWriteMode::DataSync,
        },
        directory_entries: 128,
        directory_name_bytes: 16384,
    }
}
fn io_limits() -> ozzy_io::Limits {
    ozzy_io::Limits {
        shards: 1,
        data: Quota {
            operations: 4,
            bytes: 2 * 1024 * 1024,
        },
        progress: Quota {
            operations: 4,
            bytes: 2 * 1024 * 1024,
        },
    }
}
fn identity() -> GroupIdentity {
    GroupIdentity {
        group_id: GroupId::from_bytes([1; 16]),
        replica_node_id: NodeId::from_bytes([2; 16]),
        volume_id: VolumeId::from_bytes([3; 16]),
        store_id: StoreId::from_bytes([4; 16]),
        store_generation: 1,
    }
}
fn spec(mode: CommitMode) -> Format {
    Format {
        identity: identity(),
        configuration_epoch: 1,
        commit_mode: mode,
        first_segment: SegmentHeader::new(identity().group_id, 1, None, Digest::ZERO, 32768)
            .unwrap(),
        configuration: b"test deployment".to_vec(),
    }
}
fn setup(image: Image) -> (Controller, Local) {
    setup_with_space(image, 8 * 1024 * 1024)
}
fn setup_with_space(image: Image, total_bytes: usize) -> (Controller, Local) {
    let (controller, mut clients) = Controller::new(
        simulation::Config {
            limits: io_limits(),
            handles: 32,
            image: ImageLimits {
                nodes: 512,
                directory_entries: 2048,
                file_bytes: 256 * 1024,
                total_bytes,
            },
            trace_events: 50_000,
        },
        image,
    )
    .unwrap();
    (controller, Local::new(clients.remove(0)))
}
fn operation(journal: &Journal) -> CanonicalOperation<'static> {
    let chain = journal.writer.written_position().next_chain();
    CanonicalOperation {
        group_id: identity().group_id,
        configuration_epoch: 1,
        original_view: 0,
        op_number: chain.next_op_number(),
        previous_digest: chain.previous_digest(),
        kind: OperationKind::Barrier,
        body: &[1; 16],
    }
}

fn empty_journal() -> (Controller, Journal) {
    empty_journal_in(setup(Image::default()))
}
fn empty_journal_in((mut controller, io): (Controller, Local)) -> (Controller, Journal) {
    let journal = drive(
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
    (controller, journal)
}
async fn append_confirmed(journal: &mut Journal) -> WriterPosition {
    let operation = operation(journal);
    let written = journal.append(&[operation]).await.unwrap();
    journal.sync_through(written).await.unwrap();
    journal.publish_durable_progress().await.unwrap();
    written
}
async fn open(io: Local, generation: u128) -> Result<Journal, DirectoryError> {
    Journal::open(
        "/group".into(),
        io,
        crate::ExpectedStore {
            identity: identity(),
            configuration: Some(b"test deployment"),
        },
        JournalGeneration(generation),
        limits(),
    )
    .await
}
/// Calls `crash_at` with one cut after the other, until the work that it cuts
/// off ends before the cut. It says whether it did. Once with each completion
/// delivered right after its job ran, and once a step later.
fn every_cut(most: usize, mut crash_at: impl FnMut(usize, bool) -> bool) {
    for immediate in [true, false] {
        assert!(
            (0..most).any(|cut| crash_at(cut, immediate)),
            "the work did not end within {most} steps"
        );
    }
}

/// Runs `future` for `cut` steps. Each runs the oldest storage job, or delivers
/// its completion: in the same step, if `immediate`. `true` once it ended.
fn run_cut<T, E: std::fmt::Debug>(
    controller: &mut Controller,
    future: impl std::future::Future<Output = Result<T, E>>,
    cut: usize,
    immediate: bool,
) -> bool {
    let mut future = std::pin::pin!(future);
    for _ in 0..cut {
        if let Poll::Ready(result) = poll(future.as_mut()) {
            result.unwrap();
            return true;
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
    false
}

fn baseline() -> Image {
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
    drive(&mut controller, append_confirmed(&mut journal));
    drop(journal);
    controller.crash(true).unwrap().0
}

/// Access without a journal, for damage that a later open must handle.
fn raw_access(io: &Local) -> Access {
    Access::new(io.clone(), None)
}
/// Replace or create a whole file outside the journal and make it durable.
fn write_file(controller: &mut Controller, access: &Access, path: &str, bytes: &[u8]) {
    let path = PathBuf::from(path);
    let mode = if controller.image().exists(&path, false) {
        ozzy_io::OpenMode::ReadWrite
    } else {
        ozzy_io::OpenMode::CreateNew
    };
    let handle = drive(controller, access.open(path.clone(), mode, false, false)).unwrap();
    set_length(controller, access, &handle, bytes.len() as u64);
    drive(controller, access.write_all(&handle, 0, bytes)).unwrap();
    drive(controller, access.sync(&handle)).unwrap();
    drive(
        controller,
        access.sync_directory(path.parent().unwrap().into()),
    )
    .unwrap();
}
fn set_length(controller: &mut Controller, access: &Access, handle: &ozzy_io::Handle, length: u64) {
    let handle = handle.clone();
    drive(
        controller,
        access.done(Operation::SetLength { handle, length }),
    )
    .unwrap();
}
fn remove_file(controller: &mut Controller, access: &Access, path: &str) {
    let path = PathBuf::from(path);
    drive(
        controller,
        access.done(Operation::RemoveFile { path: path.clone() }),
    )
    .unwrap();
    drive(
        controller,
        access.sync_directory(path.parent().unwrap().into()),
    )
    .unwrap();
}

#[cfg(target_os = "linux")]
fn real_backend(aio: bool) -> (crate::test_io::RealBackend, Local) {
    crate::test_io::RealBackend::start(
        aio,
        ozzy_io_pool::Config {
            threads: 1,
            max_inflight: 1,
            handles: 32,
            limits: io_limits(),
        },
    )
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn pool_and_aio_journals_exchange_rolls_and_progress() {
    for aio in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("group");
        let (backend, io) = real_backend(aio);
        let mut limits = limits();
        limits.io.direct = aio;
        let mut journal = Journal::format(
            path.clone(),
            io,
            spec(CommitMode::External),
            JournalGeneration(1),
            limits,
        )
        .await
        .unwrap();
        let first = append_confirmed(&mut journal).await;
        let mut next = journal.next_manifest().unwrap();
        next.accepted = position_before(first.next_chain()).unwrap();
        next.committed = next.accepted;
        journal.install_metadata(next, None).await.unwrap().unwrap();
        let journal = Box::pin(prepared_roll::roll_real(journal)).await;
        let mut journal = Box::pin(pipeline::append_real_shared(journal)).await;
        let mut seen = Vec::new();
        steps::replay(&journal, |operation| seen.push(operation.op_number))
            .await
            .unwrap();
        assert_eq!(seen, [1, 2]);
        assert_eq!(journal.committed_position().unwrap().op_number, 1);
        history::check_real_history(&mut journal).await;
        let journal = Box::pin(suffix::check_real_suffix(journal)).await;
        drop(journal);
        backend.shutdown().await;
        // The other backend continues the same files.
        let (backend, io) = real_backend(!aio);
        limits.io.direct = !aio;
        let mut exchanged = open_real(&path, io, 2, limits).await;
        assert_eq!(exchanged.accepted_position().unwrap().op_number, 2);
        assert_eq!(exchanged.committed_position().unwrap().op_number, 1);
        append_confirmed(&mut exchanged).await;
        drop(exchanged);
        backend.shutdown().await;
        let (backend, io) = real_backend(aio);
        limits.io.direct = aio;
        let journal = open_real(&path, io, 3, limits).await;
        assert_eq!(journal.accepted_position().unwrap().op_number, 3);
        assert_eq!(journal.manifest.segments.len(), 2);
        drop(journal);
        backend.shutdown().await;
    }
}

#[cfg(target_os = "linux")]
async fn open_real(path: &Path, io: Local, generation: u128, limits: Limits) -> Journal {
    Journal::open(
        path.to_path_buf(),
        io,
        crate::ExpectedStore {
            identity: identity(),
            configuration: Some(b"test deployment"),
        },
        JournalGeneration(generation),
        limits,
    )
    .await
    .unwrap()
}

#[test]
fn every_roll_execution_and_observation_cut_recovers_confirmed_history() {
    let image = baseline();
    every_cut(200, |cut, immediate_delivery| {
        let (mut controller, io) = setup(image.clone());
        let mut journal = drive(&mut controller, open(io, 2)).unwrap();
        let done = run_cut(
            &mut controller,
            journal.roll_active(32768, 4),
            cut,
            immediate_delivery,
        );
        if cut != 0 && !done {
            assert!(journal.is_faulted());
        }
        drop(journal);
        let (mut controller, io) = setup(controller.crash(true).unwrap().0);
        let journal = drive(&mut controller, open(io, 3)).unwrap();
        assert_eq!(journal.accepted_position().unwrap().op_number, 1);
        assert!([1, 2].contains(&journal.manifest.segments.len()));
        let mut replayed = Vec::new();
        drive(
            &mut controller,
            steps::replay(&journal, |operation| replayed.push(operation.op_number)),
        )
        .unwrap();
        assert_eq!(replayed, [1]);
        if done {
            assert_eq!(journal.manifest.segments.len(), 2);
        }
        done
    });
}

#[test]
fn failed_progress_publication_fences_until_recovery_without_claiming_success() {
    for after in [false, true] {
        let (mut controller, io) = setup(baseline());
        let mut journal = drive(&mut controller, open(io, 2)).unwrap();
        let op = operation(&journal);
        let written = drive(&mut controller, journal.append(&[op])).unwrap();
        drive(&mut controller, journal.sync_through(written)).unwrap();
        let result = drive_with(
            &mut controller,
            journal.publish_durable_progress(),
            |operation| {
                if matches!(operation, Operation::WriteSynced { .. }) {
                    if after {
                        Effect::FailAfter(io::ErrorKind::Other)
                    } else {
                        Effect::FailBefore(io::ErrorKind::Other)
                    }
                } else {
                    Effect::Normal
                }
            },
        );
        assert!(result.is_err() && journal.is_faulted());
        assert!(matches!(
            drive(&mut controller, journal.roll_active(32768, 4)),
            Err(DirectoryError::Writer(WriterError::Faulted))
        ));
        drop(journal);
        let (mut controller, io) = setup(controller.crash(true).unwrap().0);
        let journal = drive(&mut controller, open(io, 3)).unwrap();
        assert_eq!(journal.accepted_position().unwrap().op_number, 2);
    }
}

#[test]
fn local_durable_progress_never_protects_unsynchronized_groups() {
    let (mut controller, io) = setup(Image::default());
    let mut chosen = limits();
    chosen.io.write_mode = SegmentWriteMode::Buffered;
    let mut journal = drive(
        &mut controller,
        Journal::format(
            "/group".into(),
            io,
            spec(CommitMode::LocalDurable),
            JournalGeneration(1),
            chosen,
        ),
    )
    .unwrap();
    let op = operation(&journal);
    let written = drive(&mut controller, journal.append(&[op])).unwrap();
    assert_eq!(journal.accepted_position().unwrap().op_number, 1);
    assert_eq!(journal.committed_position().unwrap(), LogPosition::GENESIS);
    assert!(matches!(
        drive(&mut controller, journal.publish_durable_progress()),
        Err(DirectoryError::PositionNotDurable(1))
    ));
    assert!(!journal.is_faulted());
    drive(&mut controller, journal.sync_through(written)).unwrap();
    drive(&mut controller, journal.publish_durable_progress()).unwrap();
    drop(journal);
    let (mut controller, io) = setup(controller.crash(true).unwrap().0);
    let journal = drive(&mut controller, open(io, 2)).unwrap();
    assert_eq!(journal.committed_position().unwrap().op_number, 1);
}

#[test]
fn sealed_corruption_is_refused_before_active_recovery_can_modify_bytes() {
    let (mut controller, io) = setup(baseline());
    let mut journal = drive(&mut controller, open(io.clone(), 2)).unwrap();
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    let access = journal.access.clone();
    let file = drive(
        &mut controller,
        access.open(
            PathBuf::from("/group/segments/1.log"),
            ozzy_io::OpenMode::ReadWrite,
            false,
            false,
        ),
    )
    .unwrap();
    drive(
        &mut controller,
        access.execute(
            Class::Progress,
            Operation::Write {
                handle: file.clone(),
                offset: crate::SEGMENT_HEADER_BYTES as u64 + 16,
                data: WriteBuffer::from_vec(vec![99]),
            },
        ),
    )
    .unwrap();
    drive(&mut controller, access.sync(&file)).unwrap();
    drop(journal);
    drop(access);
    drop(file);
    let before = controller
        .image()
        .bytes(Path::new("/group/segments/2.log"), false)
        .unwrap()
        .to_vec();
    assert!(drive(&mut controller, open(io, 3)).is_err());
    assert_eq!(
        controller
            .image()
            .bytes(Path::new("/group/segments/2.log"), false)
            .unwrap(),
        before
    );
}

#[test]
fn impossible_limits_reject_format_before_any_file_effect() {
    for invalid in 0..5 {
        let (mut controller, io) = setup(Image::default());
        let mut limits = limits();
        match invalid {
            0 => limits.decode.max_groups = 0,
            1 => limits.directory_entries = usize::MAX,
            2 => limits.io.max_segment_bytes = 8192,
            3 => limits.checkpoint.max_chunks = 0,
            4 => limits.metadata.max_segments = 0,
            _ => unreachable!(),
        }
        let mut future = std::pin::pin!(Journal::format(
            "/group".into(),
            io,
            spec(CommitMode::External),
            JournalGeneration(1),
            limits,
        ));
        assert!(matches!(poll(future.as_mut()), Poll::Ready(Err(_))));
        assert_eq!(controller.jobs().len(), 0);
        assert!(
            controller
                .image()
                .bytes(Path::new("/group/identity"), false)
                .is_err()
        );
        // No queued work is needed to observe the refusal.
        controller.crash(true).unwrap();
    }
}

#[test]
fn append_cannot_write_groups_its_own_recovery_limits_reject() {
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
    let original = journal.written_position().unwrap();
    for kind in 0..4 {
        journal.limits.decode = limits().decode;
        match kind {
            0 => journal.limits.decode.max_entries = 1,
            1 => journal.limits.decode.max_decoded_body_bytes = 15,
            2 => {
                journal.limits.decode.max_decoded_body_bytes = 16;
                journal.limits.decode.max_group_decoded_body_bytes = 16;
            }
            3 => journal.limits.decode.max_entry_bytes = crate::ENTRY_HEADER_BYTES,
            _ => unreachable!(),
        }
        let count = if kind == 0 || kind == 2 { 2 } else { 1 };
        let operations: Vec<_> = (0..count).map(|_| operation(&journal)).collect();
        assert!(drive(&mut controller, journal.append(&operations)).is_err());
        assert_eq!(journal.written_position().unwrap(), original);
        assert!(!journal.is_faulted());
    }
    journal.limits.decode = limits().decode;
    journal.limits.decode.max_groups = 1;
    drive(&mut controller, append_confirmed(&mut journal));
    let op = operation(&journal);
    assert!(matches!(
        drive(&mut controller, journal.append(&[op])),
        Err(DirectoryError::Codec(CodecError::LimitExceeded {
            kind: "physical group count",
            ..
        }))
    ));
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    drive(&mut controller, append_confirmed(&mut journal));
    assert_eq!(journal.accepted_position().unwrap().op_number, 2);
}

async fn pool_open(path: PathBuf) -> Result<(), DirectoryError> {
    let (pool, mut clients) = ozzy_io_pool::Pool::new(ozzy_io_pool::Config {
        threads: 1,
        max_inflight: 1,
        handles: 32,
        limits: io_limits(),
    })
    .unwrap();
    let result = Journal::open(
        path,
        Local::new(clients.remove(0)),
        crate::ExpectedStore {
            identity: identity(),
            configuration: Some(b"test deployment"),
        },
        JournalGeneration(9),
        limits(),
    )
    .await;
    let result = result.map(drop);
    pool.shutdown().await;
    result
}

#[tokio::test]
async fn selected_checkpoint_is_read_and_validated_before_active_tail_repair() {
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
        path.clone(),
        Local::new(clients.remove(0)),
        spec(CommitMode::LocalDurable),
        JournalGeneration(1),
        limits(),
    )
    .await
    .unwrap();
    append_confirmed(&mut journal).await;
    steps::publish_manifest(&mut journal).await.unwrap();
    let id = ozzy_proto::CheckpointId::from_bytes([0x55; 16]);
    let state = b"selected checkpoint state";
    let schema = Digest::from_bytes([0x56; 32]);
    let files = steps::write_checkpoint(&journal, id, schema, 8, state)
        .await
        .unwrap();
    steps::select_checkpoint(&mut journal, &files)
        .await
        .unwrap();
    drop(files);
    let checkpoint_path = path.join("checkpoints").join(crate::checkpoint_name(id));
    drop(journal);
    pool.shutdown().await;

    let (pool, mut clients) = ozzy_io_pool::Pool::new(ozzy_io_pool::Config {
        threads: 1,
        max_inflight: 1,
        handles: 32,
        limits: io_limits(),
    })
    .unwrap();
    let journal = Journal::open(
        path.clone(),
        Local::new(clients.remove(0)),
        crate::ExpectedStore {
            identity: identity(),
            configuration: Some(b"test deployment"),
        },
        JournalGeneration(3),
        limits(),
    )
    .await
    .unwrap();
    assert_eq!(
        steps::checkpoint_state(&journal).await.unwrap().unwrap(),
        state
    );
    steps::replay(&journal, |_| panic!("checkpoint already covers history"))
        .await
        .unwrap();
    drop(journal);
    pool.shutdown().await;

    let segment_path = path.join("segments/1.log");
    let original = std::fs::read(&segment_path).unwrap();
    // This tail would be erased by recovery if checkpoint validation were late.
    let mut damaged_tail = original;
    damaged_tail.resize(32768, 0);
    damaged_tail[8192] = 99;
    std::fs::write(&segment_path, &damaged_tail).unwrap();
    let chunk = checkpoint_path.join(crate::checkpoint::chunk_name(0));
    let bytes = std::fs::read(&chunk).unwrap();
    std::fs::write(&chunk, [0; 8]).unwrap();
    assert!(pool_open(path.clone()).await.is_err());
    assert_eq!(std::fs::read(&segment_path).unwrap(), damaged_tail);
    std::fs::write(&chunk, &bytes).unwrap();
    let extra = checkpoint_path.join("unexpected");
    std::fs::write(&extra, b"extra").unwrap();
    assert!(pool_open(path.clone()).await.is_err());
    std::fs::remove_file(extra).unwrap();
    std::fs::remove_file(&chunk).unwrap();
    assert!(pool_open(path).await.is_err());
    assert_eq!(std::fs::read(&segment_path).unwrap(), damaged_tail);
}
