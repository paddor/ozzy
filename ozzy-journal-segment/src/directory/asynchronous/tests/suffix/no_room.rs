//! A device without room, at every operation of an attempt that takes space.
//! Each time the attempt goes without a trace, and a later one succeeds.

use super::leftovers::{leave_segments, names};
use super::voter::{OFFER, PACKED, catch_up, held, new, old, try_catch_up, voter};
use super::*;
use std::collections::BTreeSet;

/// A device whose space ends at one operation.
pub(in super::super) struct Ending {
    /// Operations that still find room.
    left: usize,
    /// What the first one without room reports.
    error: io::ErrorKind,
    /// The operation that found none.
    pub(in super::super) at: Option<String>,
    /// The file whose replacement ends the attempt. Space is back then.
    last: &'static str,
    ended: bool,
    /// A log was selected and opens, before the new configuration.
    selected: bool,
}

impl Ending {
    pub(in super::super) fn after(operations: usize, error: io::ErrorKind) -> Self {
        Self {
            left: operations,
            error,
            at: None,
            last: "CURRENT",
            ended: false,
            selected: false,
        }
    }

    /// For an attempt that goes on after its log is selected, and ends with a
    /// new configuration.
    pub(in super::super) fn until_configured(self) -> Self {
        Self {
            last: "CONFIGURATION",
            ..self
        }
    }

    /// Fail the first operation past the end that takes space, and from
    /// there every barrier, which can report that there was none. No later
    /// one may take any. The opening of a selected log is left out: it writes
    /// at most a manifest, and the log just had the reserve beside it.
    pub(in super::super) fn effect(&mut self, operation: &Operation) -> Effect {
        let name = match operation {
            Operation::Open {
                mode: ozzy_io::OpenMode::CreateNew,
                path,
                ..
            } => {
                self.selected &= !path.to_string_lossy().contains("CONFIGURATION");
                "open"
            }
            Operation::CreateFile { path, .. } => {
                self.selected &= !path.to_string_lossy().contains("CONFIGURATION");
                "create"
            }
            Operation::Write { .. } => "write",
            Operation::Allocate { .. } => "allocate",
            Operation::SetLength { .. } => "set length",
            Operation::CreateDirectory { .. } => "create directory",
            Operation::HardLink { .. } => "link",
            Operation::Sync { .. } if self.at.is_some() => {
                return Effect::FailBefore(self.error);
            }
            Operation::Sync { .. } => "sync",
            // A segment that nothing selects is the spare again.
            Operation::Rename { destination, .. } if destination.ends_with("spare.log") => {
                return Effect::Normal;
            }
            Operation::Rename { destination, .. } => {
                self.ended |= destination.ends_with(self.last);
                self.selected = destination.ends_with("CURRENT");
                "rename"
            }
            _ => return Effect::Normal,
        };
        if self.ended || self.selected {
            return Effect::Normal;
        }
        assert!(self.at.is_none(), "{name} after there was no room");
        if self.left > 0 {
            self.left -= 1;
            return Effect::Normal;
        }
        self.at = Some(name.to_owned());
        match operation {
            Operation::Write { .. } | Operation::CreateFile { .. } => Effect::WriteThenError {
                bytes: 1,
                error: self.error,
            },
            _ => Effect::FailBefore(self.error),
        }
    }
}

/// Every file of the group, and the space the device has left once its
/// directories are durable.
pub(in super::super) fn contents(controller: &mut Controller, io: &Local) -> (Vec<String>, u64) {
    controller.limit_space(Some(8 * 1024 * 1024));
    let mut files = Vec::new();
    for directory in ["", "/segments", "/checkpoints", "/indexes", "/staging"] {
        let directory = format!("/group{directory}");
        let path = directory.clone().into();
        drive(controller, raw_access(io).sync_directory(path)).unwrap();
        for name in names(controller, io, &directory) {
            files.push(format!("{directory}/{name}"));
        }
    }
    let path = "/group".into();
    let query = io.execute(ozzy_io::Class::Data, Operation::FreeSpace { path });
    let ozzy_io::Outcome::FreeSpace(free) = *drive(controller, query).unwrap() else {
        panic!("the backend answers the query");
    };
    (files, free)
}

#[test]
fn a_voter_without_room_keeps_its_log_and_leaves_no_file() {
    let image = voter();
    let (mut steps, mut operations) = (BTreeSet::new(), BTreeSet::new());
    for (error, offer) in [
        (io::ErrorKind::StorageFull, OFFER),
        (io::ErrorKind::QuotaExceeded, PACKED),
    ] {
        for room in 0.. {
            assert!(room < 500, "the replacement must finish");
            let (mut controller, io) = setup(image.clone());
            let mut journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
            drive(&mut controller, journal.remove_unselected())
                .unwrap()
                .unwrap();
            let before = contents(&mut controller, &io);
            let current = journal.current();

            let mut device = Ending::after(room, error);
            let attempt = drive_with(
                &mut controller,
                Box::pin(try_catch_up(journal, offer)),
                |operation| device.effect(operation),
            );
            let (journal, step) = match attempt.unwrap() {
                Err(given_up) => given_up,
                Ok(journal) => {
                    assert_eq!(device.at, None, "{room}");
                    assert_eq!(held(&mut controller, &journal), new(offer));
                    break;
                }
            };
            let at = device.at.unwrap();
            let after = contents(&mut controller, &io);
            assert_eq!(after, before, "{step}: no room to {at}");
            assert_eq!(journal.current(), current);
            assert_eq!(held(&mut controller, &journal), old());
            steps.insert(step);
            operations.insert(at);

            let journal = if room % 2 == 0 {
                drop(journal);
                let (restarted, io) = setup(controller.crash(true).unwrap().0);
                controller = restarted;
                let journal = drive(&mut controller, open(io, 21)).unwrap();
                assert_eq!(held(&mut controller, &journal), old());
                journal
            } else {
                journal
            };
            let journal = drive(&mut controller, Box::pin(catch_up(journal, offer))).unwrap();
            assert_eq!(held(&mut controller, &journal), new(offer));
        }
    }
    let all_steps = ["append", "begin", "finish", "index", "push", "receive"];
    assert!(steps.into_iter().eq(all_steps));
    let all_operations = [
        "allocate",
        "create",
        "create directory",
        "link",
        "open",
        "rename",
        "sync",
        "write",
    ];
    assert!(operations.iter().eq(all_operations), "{operations:?}");
}

/// Before the first cleanup after a new configuration, that is synchronized.
#[test]
fn leftovers_stay_until_the_configuration_is_durable() {
    let (mut controller, mut journal) = empty_journal();
    journal.directory.configuration_replaced();
    let io = journal.access.io.clone();
    leave_segments(&mut controller, &journal, 1);
    let before = names(&mut controller, &io, "/group/segments");
    let removed = drive_with(
        &mut controller,
        Box::pin(journal.remove_unselected()),
        |operation| match operation {
            Operation::Sync { .. } => Effect::FailBefore(io::ErrorKind::QuotaExceeded),
            _ => Effect::Normal,
        },
    );
    let full = removed.unwrap().unwrap_err();
    assert_eq!(full.error.kind(), io::ErrorKind::QuotaExceeded);
    assert_eq!(names(&mut controller, &io, "/group/segments"), before);
    drive(&mut controller, journal.remove_unselected())
        .unwrap()
        .unwrap();
    let segments = journal.manifest.segments.iter();
    let selected: Vec<_> = segments.map(|segment| segment.file_name()).collect();
    let mut left = names(&mut controller, &io, "/group/segments");
    left.retain(|name| name != "spare.log");
    assert_eq!(left, selected);
}

#[test]
fn leftovers_go_from_a_device_without_any_room() {
    let (mut controller, io) = setup(voter());
    let journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
    let mut journal = drive(&mut controller, Box::pin(catch_up(journal, OFFER))).unwrap();
    let mut old = names(&mut controller, &io, "/group/segments");
    old.retain(|name| ["1.log", "2.log", "3.log", "4.log"].contains(&name.as_str()));
    assert_eq!(old.len(), 4);

    let mut refused = BTreeSet::new();
    let removed = drive_with(
        &mut controller,
        Box::pin(journal.remove_unselected()),
        |operation| {
            let name = match operation {
                Operation::Rename { .. } => "rename",
                Operation::Sync { .. } => "sync",
                _ => return Effect::Normal,
            };
            refused.insert(name);
            Effect::FailBefore(io::ErrorKind::StorageFull)
        },
    );
    removed.unwrap().unwrap();
    assert!(refused.into_iter().eq(["rename", "sync"]));
    let segments = journal.manifest.segments.iter();
    let selected: Vec<_> = segments.map(|segment| segment.file_name()).collect();
    assert_eq!(names(&mut controller, &io, "/group/segments"), selected);
    assert_eq!(names(&mut controller, &io, "/group/checkpoints").len(), 1);
    assert_eq!(held(&mut controller, &journal), new(OFFER));
}

#[test]
fn a_crash_while_a_voter_gives_up_leaves_its_log_whole() {
    let image = voter();
    let (mut controller, io) = setup(image.clone());
    let journal = drive(&mut controller, open(io, 20)).unwrap();
    let mut device = Ending::after(500, io::ErrorKind::StorageFull);
    let attempt = Box::pin(try_catch_up(journal, OFFER));
    let caught_up = drive_with(&mut controller, attempt, |operation| {
        device.effect(operation)
    });
    assert!(caught_up.unwrap().is_ok());
    // Everything is published, and the last barrier finds no room.
    let room = 500 - device.left - 1;

    for cut in 0.. {
        assert!(cut < 500, "giving up must finish");
        let (mut controller, io) = setup(image.clone());
        let journal = drive(&mut controller, open(io, 20)).unwrap();
        let mut device = Ending::after(room, io::ErrorKind::StorageFull);
        let mut attempt = Box::pin(try_catch_up(journal, OFFER));
        let mut left = cut;
        let given_up = loop {
            if let Poll::Ready(attempt) = poll(attempt.as_mut()) {
                let (_, step) = attempt.unwrap().unwrap_err();
                assert_eq!(step, "finish");
                break true;
            }
            let Some(&(job, _)) = controller.jobs().first() else {
                continue;
            };
            if device.at.is_some() {
                if left == 0 {
                    break false;
                }
                left -= 1;
            }
            let effect = device.effect(controller.operation(job).unwrap().unprotected());
            controller.execute(job, effect).unwrap();
            controller.deliver(job).unwrap();
        };
        drop(attempt);
        let (mut controller, io) = setup(controller.crash(true).unwrap().0);
        let journal = drive(&mut controller, open(io, 21)).unwrap();
        assert_eq!(held(&mut controller, &journal), old());
        if given_up {
            assert!(cut > 20, "{cut}");
            break;
        }
    }
}

/// A journal one segment below the limit, with small groups worth packing,
/// and all but its last operations sealed.
fn sparse() -> Image {
    let (mut controller, mut journal) = empty_journal();
    for segment in 0..15 {
        for _ in 0..3 {
            drive(&mut controller, append_confirmed(&mut journal));
        }
        if segment < 14 {
            drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
        }
    }
    let mut next = journal.next_manifest().unwrap();
    next.accepted = journal.accepted_position().unwrap();
    next.committed = next.accepted;
    drive(&mut controller, journal.install_metadata(next, None))
        .unwrap()
        .unwrap();
    drop(journal);
    controller.crash(true).unwrap().0
}

/// Install `suffix` after the committed prefix. Without room it gives up and
/// returns the journal and the failed step.
async fn try_install(
    journal: Journal,
    suffix: &[CanonicalOperation<'_>],
) -> Result<Result<Journal, (Journal, &'static str)>, Error> {
    let last = position(*suffix.last().unwrap());
    let replacement = SuffixReplacement {
        segment_capacity: 16384,
        ..request(&journal, last)
    };
    let request = stream_request(replacement, last);
    let mut installer = match journal.begin_suffix_replacement(request).await? {
        Ok(installer) => installer,
        Err(full) => return Ok(Err((*full.left, "begin"))),
    };
    for chunk in suffix.chunks(2) {
        if installer.append_chunk(chunk).await?.is_err() {
            return Ok(Err((installer.abort().await?, "append")));
        }
    }
    match Box::pin(installer.finish()).await? {
        Ok(journal) => Ok(Ok(journal)),
        Err(full) => Ok(Err((full.left.abort().await?, "finish"))),
    }
}

#[test]
fn a_view_change_without_room_leaves_no_packed_or_staged_segment() {
    let image = sparse();
    let mut steps = BTreeSet::new();
    for room in 0.. {
        assert!(room < 500, "the installation must finish");
        let (mut controller, io) = setup(image.clone());
        let mut journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
        drive(&mut controller, journal.remove_unselected())
            .unwrap()
            .unwrap();
        let before = contents(&mut controller, &io);
        let selected = journal.manifest.segments.clone();
        let suffix = operations(journal.committed_position().unwrap(), &BODIES, 1);

        // A cleanup pass may run beside a view change.
        let mut cleanup = journal.capture_unselected().unwrap();
        let mut device = Ending::after(room, io::ErrorKind::StorageFull);
        let attempt = drive_with(
            &mut controller,
            Box::pin(try_install(journal, &suffix)),
            |operation| device.effect(operation),
        );
        let (journal, step) = match attempt.unwrap() {
            Err(given_up) => given_up,
            Ok(journal) => {
                assert_eq!(device.at, None, "{room}");
                let segments = &journal.manifest.segments;
                assert!(segments.iter().any(|segment| segment.file_generation > 0));
                assert!(steps.into_iter().eq(["append", "begin", "finish"]));
                break;
            }
        };
        let at = device.at.unwrap();
        let after = contents(&mut controller, &io);
        assert_eq!(after, before, "{step}: no room to {at}");
        assert_eq!(journal.manifest.segments, selected);
        assert_eq!(drive(&mut controller, replay(&journal)).len(), 45);
        steps.insert(step);
        drive(&mut controller, cleanup.validate()).unwrap();
        drop(cleanup);

        let installed = drive(&mut controller, Box::pin(try_install(journal, &suffix)));
        let journal = installed.unwrap().expect("the device has room again");
        assert_eq!(drive(&mut controller, replay(&journal)).len(), 57);
    }
}

#[test]
fn another_failure_is_no_lack_of_room() {
    let image = voter();
    for room in (0..).step_by(3) {
        assert!(room < 500, "the replacement must finish");
        let (mut controller, io) = setup(image.clone());
        let journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
        let mut device = Ending::after(room, io::ErrorKind::Other);
        let attempt = drive_with(
            &mut controller,
            Box::pin(try_catch_up(journal, OFFER)),
            |operation| device.effect(operation),
        );
        if device.at.is_none() {
            assert!(attempt.unwrap().is_ok());
            break;
        }
        attempt.map(drop).expect_err("a fault");
        let journal = drive(&mut controller, open(io, 21)).unwrap();
        assert_eq!(held(&mut controller, &journal), old());
    }
}

#[test]
fn a_file_that_cannot_be_removed_is_a_failure() {
    let (mut controller, io) = setup(voter());
    let journal = drive(&mut controller, open(io, 20)).unwrap();
    let mut kept = 0;
    let attempt = drive_with(
        &mut controller,
        Box::pin(try_catch_up(journal, OFFER)),
        |operation| {
            let segment = matches!(operation, Operation::Allocate { .. });
            let removal = matches!(operation, Operation::RemoveFile { .. });
            kept += usize::from(removal);
            if segment || removal {
                Effect::FailBefore(io::ErrorKind::StorageFull)
            } else {
                Effect::Normal
            }
        },
    );
    attempt.map(drop).expect_err("the segment is still there");
    assert_eq!(kept, 1);
}

#[test]
fn giving_up_leaves_a_running_cleanup_its_files() {
    let (mut controller, io) = setup(sparse());
    let journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
    let manifests = |controller: &mut Controller| {
        let mut names = names(controller, &io, "/group");
        names.retain(|name| name.contains("MANIFEST"));
        names.len()
    };
    let before = manifests(&mut controller);
    assert!(before > 2, "{before}");
    let mut cleanup = journal.capture_unselected().unwrap();
    drive(&mut controller, cleanup.validate()).unwrap();

    let accepted = journal.accepted_position().unwrap();
    let request = stream_request(request(&journal, accepted), accepted);
    let begun = drive(&mut controller, journal.begin_suffix_replacement(request));
    let installer = begun.unwrap().unwrap();
    let finished = drive_with(&mut controller, Box::pin(installer.finish()), |operation| {
        if matches!(operation, Operation::CreateFile { .. }) {
            Effect::WriteThenError {
                bytes: 1,
                error: io::ErrorKind::StorageFull,
            }
        } else {
            Effect::Normal
        }
    });
    let full = finished.unwrap().expect_err("no room");
    assert_eq!(manifests(&mut controller), before + 1);

    // The cleanup removes a manifest while the abort runs.
    let mut pass = Box::pin(cleanup.reclaim_metadata(64));
    let removal = loop {
        assert!(poll(pass.as_mut()).is_pending());
        let (job, _) = controller.jobs()[0];
        let operation = controller.operation(job).unwrap().unprotected();
        if matches!(operation, Operation::RemoveFile { .. }) {
            break job;
        }
        controller.execute(job, Effect::Normal).unwrap();
        controller.deliver(job).unwrap();
    };
    let mut abort = std::pin::pin!(full.left.abort());
    let aborted = loop {
        if let Poll::Ready(aborted) = poll(abort.as_mut()) {
            break aborted.unwrap();
        }
        let mut jobs = controller.jobs().into_iter();
        let (job, _) = jobs.find(|(job, _)| *job != removal).unwrap();
        controller.execute(job, Effect::Normal).unwrap();
        controller.deliver(job).unwrap();
    };
    drive(&mut controller, pass).unwrap();
    assert_eq!(manifests(&mut controller), 1);
    assert_eq!(aborted.accepted_position().unwrap(), accepted);
}

/// Run `attempt` on a device that others filled up to `free` bytes when it
/// asks for the `question`th time. Returns how often it asked.
fn run_with_free<T>(
    controller: &mut Controller,
    attempt: impl Future<Output = T>,
    question: usize,
    free: usize,
) -> (T, usize) {
    let mut attempt = std::pin::pin!(attempt);
    let mut asked = 0;
    for _ in 0..100_000 {
        if let Poll::Ready(result) = poll(attempt.as_mut()) {
            return (result, asked);
        }
        for (job, _) in controller.jobs() {
            let operation = controller.operation(job).unwrap().unprotected();
            if matches!(operation, Operation::FreeSpace { .. }) {
                asked += 1;
                if asked == question {
                    let used = controller.image().used_space();
                    controller.limit_space(Some(used + free));
                }
            }
            controller.execute(job, Effect::Normal).unwrap();
            controller.deliver(job).unwrap();
            controller.limit_space(None);
        }
    }
    panic!("the attempt must end")
}

#[test]
fn a_voter_leaves_room_for_a_checkpoint_and_a_segment_to_others() {
    let image = voter();
    let reserve = 256 * 1024 + 32768;
    let state = PACKED.image().len();
    let mut steps = BTreeSet::new();
    let start = || {
        let (mut controller, io) = setup(image.clone());
        let mut journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
        drive(&mut controller, journal.remove_unselected())
            .unwrap()
            .unwrap();
        (controller, io, journal)
    };
    let (mut controller, _, journal) = start();
    let attempt = Box::pin(try_catch_up(journal, PACKED));
    let (caught_up, questions) = run_with_free(&mut controller, attempt, 0, 0);
    assert!(caught_up.unwrap().is_ok());
    // The received image, the first segment, three more, what they are
    // packed into, two indexes, and the copied image.
    assert_eq!(questions, 9);

    for question in 1..=questions {
        let image = question == 1 || question == questions;
        let index = question > questions - 3 && !image;
        let bytes = match (image, index) {
            (true, _) => state,
            (_, true) => 0,
            _ => 16384,
        };
        for free in [reserve + bytes - 1, reserve + bytes] {
            let (mut controller, io, journal) = start();
            let before = contents(&mut controller, &io);
            controller.limit_space(None);
            let attempt = Box::pin(try_catch_up(journal, PACKED));
            let (attempt, _) = run_with_free(&mut controller, attempt, question, free);
            match attempt.unwrap() {
                Ok(journal) => {
                    assert_eq!(free, reserve + bytes, "question {question}");
                    assert_eq!(held(&mut controller, &journal), new(PACKED));
                }
                Err((journal, step)) => {
                    assert_eq!(free, reserve + bytes - 1, "question {question}");
                    assert_eq!(held(&mut controller, &journal), old());
                    assert_eq!(contents(&mut controller, &io), before);
                    steps.insert(step);
                }
            }
        }
    }
    assert!(
        steps
            .into_iter()
            .eq(["append", "begin", "finish", "index", "receive"])
    );
}

#[test]
fn only_a_view_change_may_take_the_last_space() {
    // It replaces the end of a log.
    let (mut controller, io) = setup(sparse());
    let journal = drive(&mut controller, open(io, 20)).unwrap();
    let suffix = operations(journal.committed_position().unwrap(), &BODIES, 1);
    let attempt = Box::pin(try_install(journal, &suffix));
    let (installed, questions) = run_with_free(&mut controller, attempt, 0, 0);
    assert!(installed.unwrap().is_ok());
    assert_eq!(questions, 0);

    // A nonvoting copy takes a whole log, as a voter does, and asks as often.
    let (mut controller, io) = setup(Image::default());
    let recovering = recovering(&mut controller, &io);
    let (mut voters, io) = setup(voter());
    let voter = drive(&mut voters, open(io, 20)).unwrap();
    let [recovering, voter] =
        [(&mut controller, recovering), (&mut voters, voter)].map(|(controller, journal)| {
            let attempt = Box::pin(try_catch_up(journal, OFFER));
            let (caught_up, questions) = run_with_free(controller, attempt, 0, 0);
            assert!(caught_up.unwrap().is_ok());
            questions
        });
    assert!(voter > 0);
    assert_eq!(recovering, voter);
}

/// A new promise or activation without room leaves the journal and its files
/// as they were, and a later one succeeds.
#[test]
fn a_manifest_without_room_changes_nothing() {
    let mut steps = BTreeSet::new();
    for room in 0.. {
        assert!(room < 100, "the manifest must be published");
        let (mut controller, io) = setup(voter());
        let mut journal = drive(&mut controller, open(io.clone(), 20)).unwrap();
        drive(&mut controller, journal.remove_unselected())
            .unwrap()
            .unwrap();
        let before = contents(&mut controller, &io);
        let current = journal.current();
        let mut next = journal.next_manifest().unwrap();
        next.promised_view += 1;
        let promised = next.promised_view;
        let mut device = Ending::after(room, io::ErrorKind::StorageFull);
        let published = drive_with(
            &mut controller,
            Box::pin(journal.install_metadata(next, None)),
            |operation| device.effect(operation),
        )
        .unwrap();
        if published.is_ok() {
            assert_eq!(device.at, None);
            assert_eq!(journal.manifest.promised_view, promised);
            break;
        }
        steps.insert(device.at.expect("something found no room"));
        assert_eq!(journal.current(), current);
        assert_eq!(contents(&mut controller, &io), before);
        let mut next = journal.next_manifest().unwrap();
        next.promised_view = promised;
        drive(&mut controller, journal.install_metadata(next, None))
            .unwrap()
            .unwrap();
        assert_eq!(journal.manifest.promised_view, promised);
    }
    for step in ["create", "sync"] {
        assert!(steps.contains(step), "{steps:?}");
    }
}
