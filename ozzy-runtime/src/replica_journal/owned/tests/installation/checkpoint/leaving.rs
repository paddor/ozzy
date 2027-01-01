//! What ends an installation before it is published, and what stays of the
//! old log after it is.

use super::*;

/// What a full device does.
pub(super) fn full(operation: &Operation) -> Effect {
    match operation {
        Operation::Write { .. } => Effect::FailBefore(std::io::ErrorKind::StorageFull),
        _ => Effect::Normal,
    }
}

impl Lagging {
    /// A copy that applied all it accepted, for which retention waits.
    pub(super) fn settled(offer: &Offer) -> Self {
        let (mut controller, io) = setup();
        let config = offer.policy.configured(2);
        let mut copy = open_replica(&mut controller, io.clone(), 2, config);
        let bodies = writer_bodies(&copy);
        store(&mut controller, &mut copy, &bodies);
        commit(&mut copy, offer.log[OWN - 2].end);
        Self::running(controller, io, copy)
    }

    /// Begin to retire the first segment behind a checkpoint of its own.
    pub(super) fn begin_retirement(&mut self) {
        let validation = self.copy.driver.begin_validation().unwrap();
        let budget = ozzy_journal_segment::RetirementBudget {
            max_segments: 1,
            max_read_bytes: 32768,
        };
        let id = CheckpointId::from_bytes([83; 16]);
        let journal = &mut self.copy.journal;
        let begun = journal.begin_retirement(validation, id, budget);
        drive(&mut self.controller, begun).unwrap();
    }

    pub(super) fn roll(&mut self) {
        let roll = self.copy.journal.begin_roll(8).unwrap();
        let done = drive(&mut self.controller, roll.publish());
        self.copy.journal.complete_roll(done).unwrap();
        self.old = selection(&self.copy.journal);
    }

    /// Stage all of `offer` that `ticket` installs, without publishing it.
    fn stage(&mut self, offer: &Offer, ticket: &InstallTicket) {
        let Self {
            controller,
            copy: Replica {
                journal, driver, ..
            },
            ..
        } = self;
        let staged = Box::pin(stage(journal, driver, offer, ticket));
        assert_eq!(drive(controller, staged).unwrap(), Ok(()));
    }

    fn abort(&mut self, ticket: &InstallTicket) {
        let abort = self.copy.journal.abort_installation(*ticket);
        assert_eq!(drive(&mut self.controller, abort).unwrap(), *ticket);
        self.assert_unchanged();
    }

    /// Promise the view that another copy asks for.
    fn promise(&mut self, view: u64) {
        let Replica {
            journal, driver, ..
        } = &mut self.copy;
        let Some(Action::PersistPromise(ticket)) = driver.poll(LAPSED).unwrap() else {
            panic!("the copy promises the later view")
        };
        assert_eq!(ticket.scope().view, view);
        assert_eq!(ticket.log().accepted, self.old.accepted);
        let promised = drive(&mut self.controller, journal.persist_promise(ticket)).unwrap();
        driver.complete_promise(promised).unwrap();
        self.old.views[1] = view;
        self.old.generation = selection(&self.copy.journal).generation;
        self.assert_unchanged();
    }
}

#[test]
fn an_aborted_installation_leaves_the_old_log() {
    let offer = Offer::of(Policy::Plain);
    for origin in ORIGINS {
        for steps in 0..4 {
            let mut lagging = Lagging::new(origin, &offer);
            let ticket = lagging.accept(&offer, offer.end());
            if steps == 3 {
                lagging.stage(&offer, &ticket);
            } else {
                let Lagging {
                    controller,
                    copy: Replica { journal, .. },
                    ..
                } = &mut lagging;
                let begun = journal.begin_installation(ticket, physical());
                drive(controller, begun).unwrap().unwrap();
                if steps == 1 {
                    let range = journal.install_range(ticket, 0, &offer.image[..100]);
                    let progress = drive(controller, range).unwrap().unwrap();
                    assert_eq!(progress.through, 100);
                } else if steps == 2 {
                    let mut buffer = journal.lease_append_buffer().unwrap();
                    buffer.push(offer.log[OWN].operation()).unwrap();
                    let chunk = journal.install_chunk(ticket, buffer);
                    drive(controller, chunk).unwrap().unwrap();
                }
            }
            lagging.abort(&ticket);
            let driver = &mut lagging.copy.driver;
            driver.suspend_installation(ticket, LAPSED).unwrap();
            lagging.catch_up(&offer);
            let late = lagging.copy.journal.abort_installation(ticket);
            let late = drive(&mut lagging.controller, late);
            assert!(
                matches!(late, Err(JournalError::InstallationMismatch)),
                "{late:?}"
            );
        }
    }
}

#[test]
fn an_unreceived_checkpoint_is_not_published() {
    let offer = Offer::of(Policy::Plain);
    let mut lagging = Lagging::new(Origin::Normal, &offer);
    let ticket = lagging.accept(&offer, offer.end());
    let Lagging {
        controller,
        copy: Replica { journal, .. },
        ..
    } = &mut lagging;
    let begun = journal.begin_installation(ticket, physical());
    drive(controller, begun).unwrap().unwrap();
    for stored in offer.retained(offer.end()) {
        let mut buffer = journal.lease_append_buffer().unwrap();
        buffer.push(stored.operation()).unwrap();
        let chunk = journal.install_chunk(ticket, buffer);
        drive(controller, chunk).unwrap().unwrap();
    }
    let finished = drive(controller, journal.finish_installation(ticket));
    assert!(finished.is_err(), "{finished:?}");
    assert!(journal.is_faulted());
}

/// The primary retired more, or serves its log under another writer.
#[test]
fn a_later_offer_replaces_a_staged_one() {
    let offer = Offer::of(Policy::Plain);
    for origin in ORIGINS {
        let mut lagging = Lagging::new(origin, &offer);
        // What a copy installs for a new view is not below what it began.
        let end = match origin {
            Origin::Normal => offer.committed,
            Origin::Installing => offer.end(),
        };
        let first = lagging.accept(&offer, end);
        lagging.stage(&offer, &first);
        let ticket = lagging.accept(&offer, offer.end());
        let begun = lagging.copy.journal.begin_installation(ticket, physical());
        drive(&mut lagging.controller, begun).unwrap().unwrap();
        lagging.abort(&ticket);
        lagging.catch_up(&offer);
    }
}

#[test]
fn a_later_view_ends_an_installation() {
    let offer = Offer::of(Policy::Plain);
    for origin in ORIGINS {
        for staged in [false, true] {
            let mut lagging = Lagging::new(origin, &offer);
            let ticket = lagging.accept(&offer, offer.end());
            if staged {
                lagging.stage(&offer, &ticket);
            } else {
                assert_eq!(
                    lagging.install(&offer, &ticket, full).unwrap(),
                    Err("begin")
                );
                let driver = &mut lagging.copy.driver;
                driver.suspend_installation(ticket, LAPSED).unwrap();
            }
            let scope = Scope {
                view: 5,
                ..lagging.copy.driver.scope()
            };
            let request = Control::StartViewChange(StartViewChange { scope });
            let peer = NodeId::from_bytes([2; 16]);
            let driver = &mut lagging.copy.driver;
            driver.receive(peer, request, LAPSED).unwrap();
            assert_eq!(driver.poll(LAPSED).unwrap(), None);
            if staged {
                lagging.abort(&ticket);
            }
            let driver = &mut lagging.copy.driver;
            driver.complete_abandon(ticket, LAPSED).unwrap();
            lagging.promise(5);
        }
    }
}

/// The next view starts from the state that the copy had applied, whether it
/// still served or had stopped already.
#[test]
fn a_copy_that_gave_up_serves_in_a_later_view() {
    for policy in [Policy::Plain, Policy::Dedup, Policy::Delay] {
        let offer = Offer::of(policy);
        for step in ["begin", "finish"] {
            let mut lagging = Lagging::settled(&offer);
            let serving = Serving::of(&lagging.copy);
            let state = lagging.copy.journal.images().unwrap().committed().clone();
            let ticket = lagging.accept(&offer, offer.end());
            let refused = lagging.install(&offer, &ticket, |operation| match operation {
                // Only the last step writes a manifest.
                Operation::CreateFile { .. } if step == "finish" => {
                    Effect::FailBefore(std::io::ErrorKind::StorageFull)
                }
                _ if step == "finish" => Effect::Normal,
                _ => full(operation),
            });
            assert_eq!(refused.unwrap(), Err(step));
            assert_eq!(lagging.copy.journal.images().is_ok(), step == "begin");
            let driver = &mut lagging.copy.driver;
            driver.suspend_installation(ticket, LAPSED).unwrap();
            lagging.keep_log();
            assert_eq!(Serving::of(&lagging.copy), serving);
            let images = lagging.copy.journal.images().unwrap();
            assert_eq!(*images.committed(), state);
        }
    }
}

/// Attempts that a crash ended each left a segment.
#[test]
fn a_copy_begins_past_any_number_of_leftovers() {
    let offer = Offer::of(Policy::Plain);
    for origin in ORIGINS {
        let mut lagging = Lagging::new(origin, &offer);
        let last = lagging.old.segments.last().unwrap().segment_id;
        for id in last + 2..=last + 3 + physical().max_orphan_probes as u64 {
            let path = lagging.copy.config.root.join(format!("segments/{id}.log"));
            maintenance::orphan(&mut lagging.controller, &lagging.io, path);
        }
        lagging.catch_up(&offer);
    }
}

/// A cleanup beside the owner removes what no manifest selects, which is
/// just what an installation writes.
#[test]
fn a_copy_begins_only_after_a_running_cleanup() {
    let offer = Offer::of(Policy::Plain);
    let mut lagging = Lagging::settled(&offer);
    lagging.clean();
    assert!(!lagging.copy.journal.retention.cleaning());
    lagging.roll();
    lagging.turn();
    assert!(lagging.copy.journal.retention.cleaning());
    let serving = Serving::of(&lagging.copy);

    let ticket = lagging.accept(&offer, offer.end());
    let begun = lagging.copy.journal.begin_installation(ticket, physical());
    let begun = drive(&mut lagging.controller, begun);
    assert!(matches!(begun, Err(JournalError::WouldBlock)), "{begun:?}");
    assert_eq!(Serving::of(&lagging.copy), serving);
    let work = lagging.copy.journal.retention.take_cleanup_work().unwrap();
    let done = drive(&mut lagging.controller, Box::pin(work.run()));
    lagging.copy.journal.complete_cleanup(done);
    lagging.assert_unchanged();
    let installed = lagging.install(&offer, &ticket, |_| Effect::Normal);
    lagging.activate(&offer, &installed.unwrap().unwrap());
}

/// What the copy built while it ran may free the room that it needs.
#[test]
fn a_refused_copy_still_selects_a_checkpoint_of_its_own() {
    let offer = Offer::of(Policy::Plain);
    let mut lagging = Lagging::settled(&offer);
    lagging.roll();
    lagging.begin_retirement();
    let work = lagging
        .copy
        .journal
        .retention
        .take_retirement_work()
        .unwrap();
    let done = drive(&mut lagging.controller, Box::pin(work.run()));
    lagging.copy.journal.retention.complete_retirement(done);
    let ticket = lagging.accept(&offer, offer.end());
    assert_eq!(
        lagging.install(&offer, &ticket, full).unwrap(),
        Err("begin")
    );
    let journal = &mut lagging.copy.journal;
    let retired = drive(&mut lagging.controller, journal.finish_retirement());
    assert!(retired.unwrap().is_some());
    let own = journal.journal.ready().unwrap().manifest().checkpoint;
    assert_eq!(prefix(own.unwrap().position), offer.log[OWN - 2].end);
    let driver = &mut lagging.copy.driver;
    driver.suspend_installation(ticket, LAPSED).unwrap();
    lagging.catch_up(&offer);
}

/// A copy keeps the log it reported to an election while the view lasts. No
/// one elects from a log that a checkpoint replaced, so its files go at once.
#[test]
fn the_old_log_goes_with_the_next_cleanup() {
    let offer = Offer::of(Policy::Plain);
    for origin in ORIGINS {
        let mut lagging = Lagging::new(origin, &offer);
        let source = lagging.copy.journal.history.source();
        assert_eq!(source.is_some(), origin == Origin::Installing);
        let ticket = lagging.accept(&offer, offer.end());
        let installed = lagging.install(&offer, &ticket, |_| Effect::Normal);
        let installed = installed.unwrap().unwrap();
        assert_eq!(installed.released(), source);
        lagging.activate(&offer, &installed);
        lagging.clean();
        let old = std::mem::replace(&mut lagging.old, selection(&lagging.copy.journal));
        assert_eq!(lagging.names("checkpoints").len(), 1);
        let left = lagging.names("segments");
        for segment in old.segments {
            let name = format!("{}.log", segment.segment_id);
            assert!(!left.contains(&name), "{name} in {left:?}");
        }
        assert_eq!(lagging.copy.driver.scope().view, old.views[1]);
    }
}

/// Cleanup is what gives a full device room again, so it cannot need any.
#[test]
fn the_old_log_goes_from_a_full_device() {
    let offer = Offer::of(Policy::Plain);
    let mut lagging = Lagging::settled(&offer);
    lagging.clean();
    lagging.catch_up(&offer);
    lagging.turn();
    let work = lagging.copy.journal.retention.take_cleanup_work().unwrap();
    let mut refused = 0;
    let cleanup = Box::pin(work.run());
    let done = drive_except(&mut lagging.controller, cleanup, None, |operation| {
        if !matches!(operation, Operation::Sync { .. } | Operation::Rename { .. }) {
            return Effect::Normal;
        }
        refused += 1;
        Effect::FailBefore(std::io::ErrorKind::StorageFull)
    });
    lagging.copy.journal.complete_cleanup(done);
    assert!(refused > 0);
    lagging.old = selection(&lagging.copy.journal);
    assert_ne!(lagging.old.checkpoint, None);
    assert!(!lagging.copy.journal.is_faulted());
    let mut left = lagging.names("segments");
    left.retain(|name| name != "spare.log");
    let selected = lagging.old.segments.iter();
    let selected: Vec<_> = selected
        .map(|segment| format!("{}.log", segment.segment_id))
        .collect();
    assert_eq!(left, selected);
}

/// A new copy in the first view accepted nothing before its primary retired
/// the start of the log.
#[test]
fn an_empty_copy_installs_the_checkpoint() {
    for policy in [Policy::Plain, Policy::Dedup, Policy::Delay] {
        let offer = Offer::of(policy);
        let (mut controller, io) = setup();
        let copy = open_replica(&mut controller, io.clone(), 2, policy.configured(2));
        let mut lagging = Lagging::running(controller, io, copy);
        assert_eq!(lagging.old.accepted, Prefix::GENESIS);
        lagging.catch_up(&offer);
    }
}
