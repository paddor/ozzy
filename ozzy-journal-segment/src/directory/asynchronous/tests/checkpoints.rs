use super::*;
use crate::{
    CanonicalCheckpointError, CanonicalRecoveryLimits, CanonicalStateRecoveryError,
    CheckpointError, checkpoint_name,
};
use ozzy_proto::CheckpointId;

mod inbox;
mod ranges;

fn id() -> CheckpointId {
    CheckpointId::from_bytes([0x77; 16])
}
fn schema() -> Digest {
    Digest::from_bytes([0x78; 32])
}
const STATE: &[u8] = b"checkpoint test state";

async fn commit(journal: &mut Journal) {
    let mut next = journal.next_manifest().unwrap();
    next.accepted = journal.accepted_position().unwrap();
    next.committed = next.accepted;
    journal.install_metadata(next, None).await.unwrap().unwrap();
}

async fn build(journal: &Journal) -> Result<CheckpointFiles, DirectoryError> {
    steps::write_checkpoint(journal, id(), schema(), 8, STATE).await
}

#[tokio::test]
async fn async_checkpoint_build_reuses_exact_artifacts_and_selects_state_after_reopen() {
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
        spec(CommitMode::External),
        JournalGeneration(1),
        limits(),
    )
    .await
    .unwrap();
    assert!(matches!(
        build(&journal).await,
        Err(DirectoryError::CheckpointAtGenesis)
    ));
    append_confirmed(&mut journal).await;
    commit(&mut journal).await;
    let first = build(&journal).await.unwrap().reference();
    let files = build(&journal).await.unwrap();
    assert_eq!(files.reference(), first);
    assert!(journal.manifest.checkpoint.is_none());
    steps::select_checkpoint(&mut journal, &files)
        .await
        .unwrap();
    assert_eq!(journal.manifest.checkpoint, Some(first));
    assert_eq!(
        steps::checkpoint_state(&journal).await.unwrap().unwrap(),
        STATE
    );
    assert!(matches!(
        steps::select_checkpoint(&mut journal, &files).await,
        Err(DirectoryError::CheckpointRegression)
    ));
    assert!(!journal.is_faulted());
    drop(files);
    drop(journal);
    pool.shutdown().await;
    let (pool, mut clients) = ozzy_io_pool::Pool::new(ozzy_io_pool::Config {
        threads: 1,
        max_inflight: 1,
        handles: 32,
        limits: io_limits(),
    })
    .unwrap();
    let reopened = Journal::open(
        path,
        Local::new(clients.remove(0)),
        crate::ExpectedStore {
            identity: identity(),
            configuration: Some(b"test deployment"),
        },
        JournalGeneration(2),
        limits(),
    )
    .await
    .unwrap();
    assert_eq!(reopened.committed_position().unwrap(), first.position);
    assert_eq!(reopened.manifest.checkpoint, Some(first));
    assert_eq!(
        steps::checkpoint_state(&reopened).await.unwrap().unwrap(),
        STATE
    );
    drop(reopened);
    pool.shutdown().await;
}

#[test]
fn conflicting_checkpoint_build_never_overwrites_the_existing_artifact() {
    let (mut controller, io) = setup(baseline());
    let mut journal = drive(&mut controller, open(io, 2)).unwrap();
    drive(&mut controller, commit(&mut journal));
    drive(&mut controller, build(&journal)).unwrap();
    let path = PathBuf::from("/group/checkpoints")
        .join(checkpoint_name(id()))
        .join("manifest");
    let before = controller.image().bytes(&path, false).unwrap().to_vec();
    let result = drive(
        &mut controller,
        steps::write_checkpoint(&journal, id(), schema(), 8, b"conflicting state"),
    );
    assert!(matches!(
        result,
        Err(DirectoryError::Checkpoint(
            CheckpointError::ImmutableConflict
        ))
    ));
    assert_eq!(controller.image().bytes(&path, false).unwrap(), before);
    assert!(journal.manifest.checkpoint.is_none());
}

#[test]
fn a_checkpoint_under_the_selected_name_must_embed_that_identity() {
    let (mut controller, io) = setup(baseline());
    let mut journal = drive(&mut controller, open(io.clone(), 2)).unwrap();
    drive(&mut controller, commit(&mut journal));
    let files = drive(&mut controller, build(&journal)).unwrap();
    let other = CheckpointId::from_bytes([0x79; 16]);
    let written = steps::write_checkpoint(&journal, other, schema(), 8, STATE);
    drop(drive(&mut controller, written).unwrap());
    let selected = steps::select_checkpoint(&mut journal, &files);
    drive(&mut controller, selected).unwrap();
    // A complete, valid checkpoint of the same position takes the name.
    let directory = |id| journal.root().join("checkpoints").join(checkpoint_name(id));
    for (from, to) in [(id(), CheckpointId::from_bytes([0x7a; 16])), (other, id())] {
        drive(
            &mut controller,
            journal.access.done(Operation::Rename {
                source: directory(from),
                destination: directory(to),
            }),
        )
        .unwrap();
    }
    let limits = CanonicalRecoveryLimits {
        checkpoint: limits().checkpoint,
        ..CanonicalRecoveryLimits::default()
    };
    assert!(matches!(
        drive(&mut controller, journal.recover_canonical_candidate(limits)),
        Err(CanonicalStateRecoveryError::Checkpoint(
            CanonicalCheckpointError::Directory(DirectoryError::CheckpointMismatch)
        ))
    ));
    drop((files, journal));
    assert!(matches!(
        drive(&mut controller, open(io, 3)),
        Err(DirectoryError::CheckpointMismatch)
    ));
}

#[test]
fn checkpoint_build_and_selection_survive_every_execution_and_observation_cut() {
    let (mut controller, io) = setup(baseline());
    let mut journal = drive(&mut controller, open(io, 2)).unwrap();
    drive(&mut controller, commit(&mut journal));
    drop(journal);
    let image = controller.crash(true).unwrap().0;
    for immediate in [false, true] {
        let mut finished = false;
        for cut in 0..500 {
            let (mut controller, io) = setup(image.clone());
            let mut journal = drive(&mut controller, open(io, 3)).unwrap();
            let done = {
                let mut future = std::pin::pin!(async {
                    let files = build(&journal).await?;
                    steps::select_checkpoint(&mut journal, &files).await
                });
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
            let journal = drive(&mut controller, open(io, 4)).unwrap();
            assert_eq!(journal.committed_position().unwrap().op_number, 1);
            let state = drive(&mut controller, steps::checkpoint_state(&journal)).unwrap();
            if let Some(state) = state {
                assert_eq!(state, STATE);
            } else {
                assert!(!done);
            }
            if done {
                finished = true;
                break;
            }
        }
        assert!(finished);
    }
}

fn selected_checkpoint() -> Image {
    let (mut controller, io) = setup(baseline());
    let mut journal = drive(&mut controller, open(io, 2)).unwrap();
    drive(&mut controller, commit(&mut journal));
    let files = drive(&mut controller, build(&journal)).unwrap();
    let selected = steps::select_checkpoint(&mut journal, &files);
    drive(&mut controller, selected).unwrap();
    drop(files);
    drop(journal);
    controller.crash(true).unwrap().0
}

#[test]
fn open_hashes_chunks_and_rejects_missing_or_extra_files() {
    let root = format!("/group/checkpoints/{}", checkpoint_name(id()));
    let chunk = |ordinal: u32| format!("{root}/CHUNK.{ordinal:08}");
    for damage in 0..4 {
        let (mut controller, io) = setup(selected_checkpoint());
        let access = raw_access(&io);
        match damage {
            0 => {
                let mut bytes = controller
                    .image()
                    .bytes(Path::new(&chunk(0)), false)
                    .unwrap()
                    .to_vec();
                bytes[0] ^= 1;
                write_file(&mut controller, &access, &chunk(0), &bytes);
            }
            1 => remove_file(&mut controller, &access, &chunk(1)),
            2 => write_file(
                &mut controller,
                &access,
                &format!("{root}/unexpected"),
                b"x",
            ),
            3 => {}
            _ => unreachable!(),
        }
        let result = drive(&mut controller, open(io, 3));
        match damage {
            0 => assert!(matches!(
                result,
                Err(DirectoryError::Checkpoint(CheckpointError::DigestMismatch(
                    "checkpoint chunk"
                )))
            )),
            1 => assert!(matches!(
                result,
                Err(DirectoryError::Checkpoint(CheckpointError::MissingChunk))
            )),
            2 => assert!(matches!(
                result,
                Err(DirectoryError::Checkpoint(CheckpointError::UnexpectedFile))
            )),
            _ => assert_eq!(
                drive(&mut controller, steps::checkpoint_state(&result.unwrap()))
                    .unwrap()
                    .unwrap(),
                STATE
            ),
        }
    }
}

#[test]
fn checkpoint_limits_are_enforced_before_publication() {
    let (mut controller, io) = setup(baseline());
    let mut journal = drive(&mut controller, open(io, 2)).unwrap();
    drive(&mut controller, commit(&mut journal));
    journal.limits.checkpoint.max_state_bytes = 3;
    assert!(matches!(
        drive(
            &mut controller,
            steps::write_checkpoint(&journal, id(), schema(), 8, b"four")
        ),
        Err(DirectoryError::Checkpoint(CheckpointError::LimitExceeded {
            kind: "checkpoint state bytes",
            ..
        }))
    ));
    assert!(!journal.is_faulted());
    for directory in ["/group/checkpoints", "/group/staging"] {
        let entries = drive(
            &mut controller,
            journal.access.list(directory.into(), 16, 4096),
        )
        .unwrap();
        assert!(entries.is_empty(), "{directory}");
    }
}
