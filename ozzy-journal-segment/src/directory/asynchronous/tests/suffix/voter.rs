//! An intact voter behind the retained history replaces its whole log by a
//! checkpoint and the operations after the retained boundary.

use super::checkpoint_transfer::receive_or_discard;
use super::leftovers::names;
use super::steps::encode_image;
use super::*;
use crate::{CanonicalCheckpointImport, CheckpointInbox, CheckpointRecovery};
use ozzy_core::state::{CanonicalState, MemoryIdentityIndex, StateLimits, StateSnapshotLimits};
use ozzy_proto::{CheckpointId, OperationId};

/// Where the voter's log and commit end, and what its checkpoint covers.
const OWN_ACCEPTED: usize = 3;
const OWN_COMMIT: usize = 2;
const OWN_CHECKPOINT: usize = 1;
/// The view the voter keeps: promised and installed.
const VIEW: u64 = 2;

/// One operation's body each, of the primary's log.
const LOG: [[u8; 16]; 16] = {
    let mut bodies = [[0; 16]; 16];
    let mut index = 0;
    while index < bodies.len() {
        bodies[index] = [index as u8 + 1; 16];
        index += 1;
    }
    bodies
};

/// The primary's log. The voter holds a prefix of it.
fn history() -> Vec<CanonicalOperation<'static>> {
    operations(LogPosition::GENESIS, &LOG, 1)
}

/// State after operation `through`, each a `Barrier` of its body's identity.
fn state_at(through: usize) -> CanonicalState {
    let mut state = CanonicalState::new(StateLimits::default());
    let mut identities = MemoryIdentityIndex::new(LOG.len());
    for (op, body) in (1..).zip(&LOG[..through]) {
        let barrier = ozzy_journal::operation::Barrier {
            operation_id: OperationId::from_bytes(*body),
        };
        let body = ozzy_journal::operation::OperationBody::Barrier(barrier);
        let plan = state.prepare(op, &body, &identities).unwrap();
        state.apply(plan, &mut identities).unwrap();
    }
    state
}

/// What the primary offers: its retained boundary, its checkpoint, and the
/// end of its log. All commit but the last operation.
#[derive(Clone, Copy)]
pub(super) struct Offer {
    boundary: usize,
    checkpoint: usize,
    accepted: usize,
    /// Operations in each chunk the primary sends, and in a staged group.
    chunk: usize,
    group: usize,
    /// Bytes of a staged segment, and how many the manifest may hold.
    capacity: u64,
    segments: usize,
}

pub(super) const OFFER: Offer = Offer {
    boundary: 4,
    checkpoint: 6,
    accepted: 11,
    chunk: 2,
    group: 2,
    capacity: 8192,
    segments: 16,
};

/// Its ten groups fill four segments, one more than allowed, so that staging
/// packs two.
pub(super) const PACKED: Offer = Offer {
    accepted: 14,
    chunk: 1,
    group: 1,
    capacity: 16384,
    segments: 3,
    ..OFFER
};

impl Offer {
    /// The checkpoint's image.
    pub(super) fn image(self) -> Vec<u8> {
        encode_image(&state_at(self.checkpoint))
    }

    fn anchor(self) -> CheckpointRecovery {
        let history = history();
        CheckpointRecovery {
            predecessor: position(history[self.boundary - 1]),
            position: position(history[self.checkpoint - 1]),
        }
    }

    fn committed(self) -> LogPosition {
        position(history()[self.accepted - 1 - usize::from(self.accepted > self.checkpoint)])
    }

    fn request(self, journal: &Journal) -> crate::SuffixRequest {
        let accepted = position(history()[self.accepted - 1]);
        let mut request = stream_request(request(journal, self.committed()), accepted);
        request.replacement.segment_capacity = self.capacity;
        request.limits.max_segments = self.segments;
        request.limits.max_group_operations = self.group;
        request
    }

    fn import(self, inbox: &CheckpointInbox) -> CanonicalCheckpointImport<'_> {
        CanonicalCheckpointImport {
            id: import_id(),
            position: self.anchor().position,
            image: inbox,
            state_limits: StateLimits::default(),
            snapshot_limits: StateSnapshotLimits::default(),
        }
    }
}

fn import_id() -> CheckpointId {
    CheckpointId::from_bytes([93; 16])
}

/// A voter in `VIEW` with a sealed segment per operation, an active one, and
/// a checkpoint of its own.
pub(super) fn voter() -> Image {
    let (mut controller, mut journal) = empty_journal();
    drive(&mut controller, async {
        let mut next = journal.next_manifest().unwrap();
        next.promised_view = VIEW;
        next.last_normal_view = VIEW;
        journal.install_metadata(next).await.unwrap().unwrap();
        for (index, op) in history()[..OWN_ACCEPTED].iter().enumerate() {
            let written = journal.append(&[*op], BodyEncoding::Raw).await.unwrap();
            journal.sync_through(written).await.unwrap();
            journal.publish_durable_progress().await.unwrap();
            if index < OWN_COMMIT {
                let mut next = journal.next_manifest().unwrap();
                next.accepted = position(*op);
                next.committed = position(*op);
                journal.install_metadata(next).await.unwrap().unwrap();
            }
            if index + 1 == OWN_CHECKPOINT {
                let id = CheckpointId::from_bytes([92; 16]);
                let state = state_at(OWN_CHECKPOINT);
                let files = steps::write_canonical_checkpoint(&journal, id, &state)
                    .await
                    .unwrap();
                steps::select_checkpoint(&mut journal, &files)
                    .await
                    .unwrap();
            }
            journal.roll_active(32768, 4).await.unwrap();
        }
    });
    drop(journal);
    controller.crash(true).unwrap().0
}

/// What a reopened voter holds: accepted and committed operation, checkpoint,
/// installed view, and the operations it replays after the checkpoint.
pub(super) type Held = (u64, u64, u64, u64, Vec<u64>);

pub(super) fn held(controller: &mut Controller, journal: &Journal) -> Held {
    let files = journal.capture_checkpoint().unwrap();
    let limits = (StateLimits::default(), StateSnapshotLimits::default());
    let state = drive(controller, files.decode_canonical_state(limits.0, limits.1)).unwrap();
    let checkpoint = files.manifest().position;
    assert_eq!(state.revision(), checkpoint.op_number);
    assert_eq!(journal.manifest.promised_view, VIEW);
    let accepted = journal.accepted_position().unwrap();
    let committed = journal.committed_position().unwrap();
    for held in [accepted, committed, checkpoint] {
        assert_eq!(held, position(history()[held.op_number as usize - 1]));
    }
    let replayed = drive(controller, replay(journal));
    (
        accepted.op_number,
        committed.op_number,
        checkpoint.op_number,
        journal.manifest.last_normal_view,
        replayed.into_iter().map(|(op, _)| op).collect(),
    )
}

pub(super) fn old() -> Held {
    (3, 2, 1, VIEW, vec![2, 3])
}

pub(super) fn new(offer: Offer) -> Held {
    let accepted = offer.accepted as u64;
    let checkpoint = offer.checkpoint as u64;
    let after = (checkpoint + 1..=accepted).collect();
    (
        accepted,
        offer.committed().op_number,
        checkpoint,
        VIEW,
        after,
    )
}

/// The whole replacement of `journal`, as a copy that catches up runs it.
/// Without room it gives up and returns the journal and the failed step.
pub(super) async fn try_catch_up(
    journal: Journal,
    offer: Offer,
) -> Result<Result<Journal, (Journal, &'static str)>, Error> {
    let received = receive_or_discard(&journal, &offer.image(), import_id()).await?;
    let inbox = match received {
        Ok(inbox) => inbox,
        Err(step) => return Ok(Err((journal, step))),
    };
    let request = offer.request(&journal);
    let begun = journal
        .begin_checkpoint_replacement(CONFIG, request, offer.anchor())
        .await?;
    let mut installer = match begun {
        Ok(installer) => installer,
        Err(full) => {
            inbox.discard().await?;
            return Ok(Err((*full.left, "begin")));
        }
    };
    for chunk in history()[offer.boundary..offer.accepted].chunks(offer.chunk) {
        if installer.append_chunk(chunk).await?.is_err() {
            inbox.discard().await?;
            assert!(matches!(
                installer.append_chunk(chunk).await,
                Err(Error::StagingFaulted)
            ));
            return Ok(Err((installer.abort().await?, "append")));
        }
    }
    let indexed = installer.build_indexes(crate::IndexBuildLimits::default());
    if indexed.await?.is_err() {
        inbox.discard().await?;
        return Ok(Err((installer.abort().await?, "index")));
    }
    let finished = Box::pin(installer.finish_with_checkpoint(offer.import(&inbox))).await?;
    inbox.discard().await?;
    match finished {
        Ok(journal) => Ok(Ok(journal)),
        Err(full) => Ok(Err((full.left.abort().await?, "finish"))),
    }
}

pub(super) async fn catch_up(journal: Journal, offer: Offer) -> Result<Journal, Error> {
    let caught_up = Box::pin(try_catch_up(journal, offer)).await?;
    Ok(caught_up.expect("the device has room"))
}

#[test]
fn a_voter_replaces_its_log_and_stays_a_voter() {
    let image = voter();
    let checkpoint_at_boundary = Offer {
        checkpoint: 4,
        ..OFFER
    };
    let nothing_after = Offer {
        checkpoint: 4,
        accepted: 4,
        ..OFFER
    };
    for offer in [OFFER, checkpoint_at_boundary, nothing_after] {
        let (mut controller, io) = setup(image.clone());
        let journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
        assert_eq!(held(&mut controller, &journal), old());
        let mut journal = drive(&mut controller, catch_up(journal, offer)).unwrap();
        assert_eq!(held(&mut controller, &journal), new(offer));
        let first = &journal.manifest.segments[0];
        assert_eq!(
            first.first_chain.next_op_number(),
            offer.boundary as u64 + 1
        );
        drive(&mut controller, journal.remove_unselected())
            .unwrap()
            .unwrap();
        for id in 1..=4 {
            let segment = PathBuf::from(format!("/group/segments/{id}.log"));
            assert!(!controller.image().exists(&segment, false));
        }
        assert_eq!(names(&mut controller, &io, "/group/checkpoints").len(), 1);
        assert_eq!(names(&mut controller, &io, "/group/staging"), [""; 0]);

        // It opens under its exact configuration, and its log continues.
        drop(journal);
        let (mut controller, io) = setup(controller.crash(true).unwrap().0);
        let mut journal = drive(&mut controller, open(io.clone(), 21)).unwrap();
        assert_eq!(held(&mut controller, &journal), new(offer));
        let next = history()[offer.accepted];
        let appended = async {
            if offer.accepted > offer.boundary {
                journal.roll_active(32768, 4).await?;
            }
            let written = journal.append(&[next], BodyEncoding::Raw).await?;
            journal.sync_through(written).await?;
            journal.publish_durable_progress().await
        };
        drive(&mut controller, appended).unwrap();
        drop(journal);
        let (mut controller, io) = setup(controller.crash(true).unwrap().0);
        let journal = drive(&mut controller, open(io, 22)).unwrap();
        assert_eq!(journal.accepted_position().unwrap(), position(next));
    }
}

#[test]
fn a_voter_keeps_its_log_unless_the_offer_is_past_its_commit_in_its_view() {
    let image = voter();
    let own = position(history()[OWN_COMMIT - 1]);
    for case in 0..11 {
        let (mut controller, io) = setup(image.clone());
        let journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
        let mut offer = OFFER;
        let mut request = offer.request(&journal);
        let mut anchor = offer.anchor();
        let mut configuration = CONFIG;
        let mut capture = None;
        match case {
            // The primary still has what follows the voter's commit.
            0 => offer.boundary = OWN_COMMIT,
            1 => offer.boundary = OWN_COMMIT - 1,
            2 | 3 => {
                let own = [LogPosition::GENESIS, position(history()[OWN_ACCEPTED - 1])];
                request.replacement.protected_committed = own[case - 2];
                request.replacement.retained = own[case - 2];
            }
            4 => request.replacement.retained = anchor.predecessor,
            5 => {
                request.replacement.promised_view = VIEW - 1;
                request.replacement.last_normal_view = VIEW - 1;
            }
            6 => request.replacement.promised_view = VIEW + 1,
            7 => configuration = b"another deployment",
            8 => anchor.position = position(history()[OFFER.accepted - 1]),
            9 => anchor.predecessor = LogPosition::GENESIS,
            _ => capture = Some(journal.capture_unselected().unwrap()),
        }
        if case < 2 {
            anchor = offer.anchor();
        }
        let begun = drive(
            &mut controller,
            journal.begin_checkpoint_replacement(configuration, request, anchor),
        );
        let error = begun.expect_err("refused");
        let expected = match case {
            0..=4 | 8 | 9 => matches!(error, Error::ProtectedCommitMismatch),
            5 | 6 => matches!(error, Error::InvalidView),
            7 => matches!(
                error,
                Error::Directory(DirectoryError::ConfigurationMismatch)
            ),
            _ => matches!(error, Error::Directory(DirectoryError::CleanupBusy)),
        };
        assert!(expected, "case {case}: {error:?}");
        drop(capture);
        let journal = drive(&mut controller, open(io, 21)).unwrap();
        assert_eq!(held(&mut controller, &journal), old());
        assert_eq!(journal.committed_position().unwrap(), own);
        let staged = PathBuf::from("/group/segments/5.log");
        assert!(!controller.image().exists(&staged, false));
    }
    // Without a checkpoint only an unfinished recovery is replaced.
    let (mut controller, io) = setup(image);
    let journal = drive(&mut controller, open(io, 20)).unwrap();
    let request = OFFER.request(&journal);
    assert!(matches!(
        drive(
            &mut controller,
            journal.begin_recovery_replacement(CONFIG, request)
        ),
        Err(Error::Directory(DirectoryError::ConfigurationMismatch))
    ));
}

/// The broker stops, or loses power, after each operation of a replacement in
/// turn.
fn cut_after_every_operation(power_loss: bool) {
    let image = voter();
    let mut selected = [0; 2];
    for cut in 0..2000 {
        let (mut controller, io) = setup(image.clone());
        let journal = drive(&mut controller, open(io, 20)).unwrap();
        let done = super::super::recovery::run_cut(
            &mut controller,
            Box::pin(catch_up(journal, OFFER)),
            cut,
            !power_loss,
        );
        let (mut controller, io) = setup(controller.crash(power_loss).unwrap().0);
        let mut journal = drive(&mut controller, open(io.clone(), 21)).unwrap();
        let found = held(&mut controller, &journal);
        let replaced = found == new(OFFER);
        assert!(replaced || found == old(), "cut {cut}: {found:?}");
        assert!(replaced || !done);
        selected[usize::from(replaced)] += 1;
        if !replaced && cut % 8 == 0 {
            // The attempt runs again after its files are gone.
            drive(&mut controller, journal.remove_unselected())
                .unwrap()
                .unwrap();
            let journal = drive(&mut controller, catch_up(journal, OFFER)).unwrap();
            assert_eq!(held(&mut controller, &journal), new(OFFER));
        }
        if done {
            break;
        }
        assert!(cut + 1 < 2000, "the replacement must finish");
    }
    assert!(selected[0] > 0 && selected[1] > 0);
}

#[test]
fn a_crash_after_any_operation_leaves_the_old_or_the_new_log_whole() {
    cut_after_every_operation(false);
}

#[test]
fn a_power_loss_after_any_operation_leaves_the_old_or_the_new_log_whole() {
    cut_after_every_operation(true);
}

#[test]
fn an_unselected_checkpoint_is_leased_until_its_log_is_selected() {
    let (mut controller, io) = setup(voter());
    let journal = drive(&mut controller, open(io, 20)).unwrap();
    let pins = journal.run.pins.clone();
    let source = journal.manifest.generation + 1;
    let staged = format!("/group/checkpoints/{}", crate::checkpoint_name(import_id()));
    let mut seen = [false; 3];
    let journal = drive_with(
        &mut controller,
        Box::pin(catch_up(journal, OFFER)),
        |operation| {
            let leased = pins.checkpoint_is_pinned(import_id()) && pins.metadata_is_pinned(source);
            match operation {
                Operation::CreateDirectory { path }
                    if path.to_string_lossy().contains(".checkpoint-") =>
                {
                    seen[0] = true;
                    assert!(leased, "while the image is written");
                }
                Operation::Rename { destination, .. } if *destination == Path::new(&staged) => {
                    seen[1] = true;
                    assert!(leased, "before it gets its name");
                }
                Operation::Rename { destination, .. } if destination.ends_with("CURRENT") => {
                    seen[2] = true;
                    assert!(leased, "until it is selected");
                }
                _ => {}
            }
            Effect::Normal
        },
    )
    .unwrap();
    assert_eq!(seen, [true; 3]);
    assert!(!pins.checkpoint_is_pinned(import_id()) && !pins.metadata_is_pinned(source));
    assert_eq!(held(&mut controller, &journal), new(OFFER));
}

#[test]
fn a_shorter_log_does_not_end_with_operations_of_an_interrupted_attempt() {
    let (mut controller, io) = setup(voter());
    let journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
    // The first source offers more than the next one, and all of it is staged.
    let longer = Offer {
        capacity: 32768,
        ..OFFER
    };
    let interrupted = drive_with(
        &mut controller,
        Box::pin(try_catch_up(journal, longer)),
        |operation| match operation {
            Operation::Rename { destination, .. } if destination.ends_with("CURRENT") => {
                Effect::FailBefore(io::ErrorKind::Other)
            }
            _ => Effect::Normal,
        },
    );
    interrupted.map(drop).expect_err("interrupted");
    let mut journal = drive(&mut controller, open(io, 21)).unwrap();
    drive(&mut controller, journal.remove_unselected())
        .unwrap()
        .unwrap();

    let shorter = Offer {
        accepted: 8,
        ..longer
    };
    let journal = drive(&mut controller, catch_up(journal, shorter)).unwrap();
    assert_eq!(held(&mut controller, &journal), new(shorter));
    drop(journal);
    let (mut controller, io) = setup(controller.crash(true).unwrap().0);
    let journal = drive(&mut controller, open(io, 22)).unwrap();
    assert_eq!(held(&mut controller, &journal), new(shorter));
}
