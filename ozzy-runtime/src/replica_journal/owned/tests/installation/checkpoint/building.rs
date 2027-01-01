//! What a copy was building or reading when another log replaced its own.

use super::*;

/// Run `build` until it writes a file, and keep that write from its end.
fn begin_to_write(controller: &mut Controller, mut build: Pin<&mut impl Future>) -> JobId {
    loop {
        assert!(poll(build.as_mut()).is_pending());
        let job = controller.jobs()[0].0;
        let operation = controller.operation(job).unwrap().unprotected();
        if matches!(operation, Operation::Write { .. }) {
            return job;
        }
        controller.execute(job, Effect::Normal).unwrap();
        controller.deliver(job).unwrap();
    }
}

/// When a build that an installation overtakes ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Built {
    BeforeInstallation,
    BeforeCleanup,
    AfterCleanup,
}

/// A copy that builds a checkpoint of its own does not wait for it. The files
/// that the build still writes are leftovers.
#[test]
fn a_copy_abandons_a_checkpoint_of_its_own() {
    let offer = Offer::of(Policy::Plain);
    for built in [
        Built::BeforeInstallation,
        Built::BeforeCleanup,
        Built::AfterCleanup,
    ] {
        let mut lagging = Lagging::settled(&offer);
        lagging.clean();
        lagging.roll();
        lagging.begin_retirement();
        let work = lagging
            .copy
            .journal
            .retention
            .take_retirement_work()
            .unwrap();
        let mut build = Box::pin(work.run());
        let written = (built != Built::BeforeInstallation)
            .then(|| begin_to_write(&mut lagging.controller, build.as_mut()));
        let mut build = Some(build);
        let mut end = |lagging: &mut Lagging| {
            let done = drive(&mut lagging.controller, build.take().unwrap());
            lagging.copy.journal.retention.complete_retirement(done);
        };
        if written.is_none() {
            end(&mut lagging);
        }

        let ticket = lagging.accept(&offer, offer.end());
        let Replica {
            journal, driver, ..
        } = &mut lagging.copy;
        let installation = Box::pin(install(journal, driver, &offer, &ticket));
        let controller = &mut lagging.controller;
        let installed = drive_except(controller, installation, written, |_| Effect::Normal);
        if built == Built::BeforeCleanup {
            end(&mut lagging);
        }
        assert!(!lagging.copy.journal.retention.retiring());
        lagging.activate(&offer, &installed.unwrap().unwrap());
        if built == Built::AfterCleanup {
            lagging.clean();
            end(&mut lagging);
        }
        lagging.clean();
        let selected = format!("{:032x}", ticket.generation().0);
        assert_eq!(lagging.names("checkpoints"), [selected], "{built:?}");
        assert_eq!(lagging.names("staging"), [""; 0]);
    }
}

impl Lagging {
    /// Install view 1, whose log is this copy's own.
    pub(super) fn keep_log(&mut self) {
        let accepted = self.old.accepted;
        let scope = Scope {
            view: 1,
            ..self.copy.driver.scope()
        };
        let from = NodeId::from_bytes([2; 16]);
        let Self {
            controller,
            copy: Replica {
                journal, driver, ..
            },
            ..
        } = self;
        let request = Control::StartViewChange(StartViewChange { scope });
        driver.receive(from, request, LAPSED).unwrap();
        if let Some(given_up) = driver.installation_ticket() {
            driver.complete_abandon(given_up, LAPSED).unwrap();
        }
        let Some(Action::PersistPromise(promise)) = driver.poll(LAPSED).unwrap() else {
            panic!("the copy promises the view")
        };
        let promised = drive(controller, journal.persist_promise(promise)).unwrap();
        driver.complete_promise(promised).unwrap();
        let start = StartView {
            scope,
            generation: JournalGeneration(7),
            accepted,
            committed: accepted,
        };
        let message = Control::StartView(start);
        driver.receive(from, message, LAPSED).unwrap();
        let start = Some(ReceivedStart { from, start });
        let proven = |_, _| Some(HistoryEvidence::Digest(accepted.digest));
        let ticket = driver.begin_install(start, JournalGeneration(50), proven);
        let ticket = ticket.unwrap();
        let begun = journal.begin_installation(ticket, kept_policy());
        drive(controller, begun).unwrap().unwrap();
        let installed = drive(controller, journal.finish_installation(ticket));
        let applied = installed.unwrap().unwrap().applied();
        driver
            .complete_installation(ticket, applied, LAPSED)
            .unwrap();
        let activation = driver.begin_activation().unwrap();
        let activated = drive(controller, journal.activate_installed(activation)).unwrap();
        driver.complete_activation(activated).unwrap();
    }
}

/// A view change selects no other checkpoint. The one that a build leaves
/// goes all the same, whenever the build ends.
#[test]
fn a_view_change_abandons_a_checkpoint_of_its_own() {
    let offer = Offer::of(Policy::Plain);
    for built in [Built::BeforeCleanup, Built::AfterCleanup] {
        let mut lagging = Lagging::settled(&offer);
        lagging.clean();
        lagging.roll();
        lagging.begin_retirement();
        let work = lagging
            .copy
            .journal
            .retention
            .take_retirement_work()
            .unwrap();
        let mut build = Box::pin(work.run());
        begin_to_write(&mut lagging.controller, build.as_mut());
        lagging.keep_log();
        if built == Built::AfterCleanup {
            lagging.clean();
        }
        let done = drive(&mut lagging.controller, build);
        lagging.copy.journal.retention.complete_retirement(done);
        assert_eq!(lagging.names("checkpoints").len(), 1);
        lagging.clean();
        assert_eq!(lagging.names("checkpoints"), [""; 0], "{built:?}");
        assert_eq!(selection(&lagging.copy.journal).checkpoint, None);
    }
}

/// An abandoned build that finds no room is no fault, and leaves nothing.
#[test]
fn an_abandoned_build_without_room_leaves_nothing() {
    let offer = Offer::of(Policy::Plain);
    let mut lagging = Lagging::settled(&offer);
    lagging.clean();
    lagging.roll();
    lagging.begin_retirement();
    let work = lagging
        .copy
        .journal
        .retention
        .take_retirement_work()
        .unwrap();
    let mut build = Box::pin(work.run());
    begin_to_write(&mut lagging.controller, build.as_mut());
    lagging.keep_log();
    assert_eq!(lagging.names("staging").len(), 1);
    let done = drive_except(&mut lagging.controller, build, None, |operation| {
        if let Operation::Write { .. } = operation {
            return Effect::FailBefore(std::io::ErrorKind::StorageFull);
        }
        Effect::Normal
    });
    lagging.copy.journal.retention.complete_retirement(done);
    lagging.clean();
    assert_eq!(lagging.names("staging"), [""; 0]);
    assert_eq!(lagging.names("checkpoints"), [""; 0]);
    assert!(!lagging.copy.journal.is_faulted());
}

/// The view stays the same, so only the writer generation tells that a read
/// began in the old log. Its end changes nothing, also when the files went.
#[test]
fn reads_of_the_old_log_end_without_effect() {
    let offer = Offer::of(Policy::Plain);
    for cleaned in [false, true] {
        let mut lagging = Lagging::settled(&offer);
        lagging.clean();
        // Only a sealed segment is checked.
        lagging.roll();
        let ticket = lagging.copy.driver.begin_validation().unwrap();
        let journal = &mut lagging.copy.journal;
        let (check, stored) = journal.storage_check().unwrap();
        let check = check.begin(stored, true).unwrap().unwrap();
        let cursor = journal.open_reader(ticket, PARTITION, None).unwrap();
        let limits = crate::replica_journal::PartitionReadLimits {
            max_records: 1,
            max_parts: 1,
            max_payload_bytes: 16,
        };
        let buffer = journal.lease_append_buffer().unwrap().into();
        let read = journal.prepare_read(cursor, limits, buffer).unwrap();

        lagging.catch_up(&offer);
        if cleaned {
            lagging.clean();
        }
        let journal = &mut lagging.copy.journal;
        let done = drive(&mut lagging.controller, check.read(u64::MAX));
        let (check, stored) = journal.storage_check().unwrap();
        assert!(check.complete(done, stored).is_err());
        let done = drive(&mut lagging.controller, read.read());
        assert!(journal.complete_read(done).is_err());
        let buffer = journal.lease_append_buffer().unwrap().into();
        assert!(journal.prepare_read(cursor, limits, buffer).is_err());
        assert!(!journal.is_faulted());
        assert_eq!(Serving::of(&lagging.copy), offer.serving);
    }
}
