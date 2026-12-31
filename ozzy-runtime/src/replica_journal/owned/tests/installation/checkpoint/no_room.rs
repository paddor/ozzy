//! A device without room and an owner without memory, at every command of an
//! installation. The copy keeps what it had, and a later attempt succeeds.

use super::*;
use std::collections::BTreeSet;
use std::io;

/// A device whose space ends at one operation.
struct Ending {
    /// Operations that still find room.
    left: usize,
    error: io::ErrorKind,
    /// The operation that found none.
    at: Option<&'static str>,
    selected: bool,
}

impl Ending {
    /// Fail the first operation past the end that takes space, and from
    /// there every barrier, which can report that there was none. No later
    /// one may take any, unless it was the barrier of a removal.
    fn effect(&mut self, operation: &Operation) -> Effect {
        let name = match operation {
            Operation::Open {
                mode: ozzy_io::OpenMode::CreateNew,
                ..
            } => "open",
            Operation::CreateFile { .. } => "create",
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
                self.selected |= destination.ends_with("CURRENT");
                "rename"
            }
            _ => return Effect::Normal,
        };
        if self.selected {
            return Effect::Normal;
        }
        if self.left > 0 {
            self.left -= 1;
            return Effect::Normal;
        }
        assert!(matches!(self.at, None | Some("sync")), "{name} later");
        self.at = Some(name);
        match operation {
            Operation::Write { .. } | Operation::CreateFile { .. } => Effect::WriteThenError {
                bytes: 1,
                error: self.error,
            },
            _ => Effect::FailBefore(self.error),
        }
    }
}

/// Offer the checkpoint to the same copy until the device has room for it,
/// each time for one operation more.
fn fill_up(policy: Policy, origin: Origin, error: io::ErrorKind) {
    let offer = Offer::of(policy);
    let mut lagging = Lagging::new(origin, &offer);
    let serving = (origin == Origin::Normal).then(|| Serving::of(&lagging.copy));
    let mut steps = BTreeSet::new();
    for room in 0.. {
        assert!(room < 500, "the installation must finish");
        let mut device = Ending {
            left: room,
            error,
            at: None,
            selected: false,
        };
        let ticket = lagging.accept(&offer, offer.end());
        let attempt = lagging.install(&offer, &ticket, |operation| device.effect(operation));
        let step = match attempt.unwrap() {
            Err(step) => step,
            Ok(installed) => {
                assert_eq!(device.at, None);
                lagging.activate(&offer, &installed);
                break;
            }
        };
        assert!(device.at.is_some());
        lagging.assert_unchanged();
        steps.insert(step);
        if steps.len() == 1 {
            assert_eq!(step, "begin");
            if let Some(serving) = &serving {
                assert_eq!(Serving::of(&lagging.copy), *serving);
                // The attempt may have used up the spare segment.
                let now = 10_000 * (room as u64 + 1);
                space_jobs(&mut lagging.controller, &mut lagging.copy.journal, now);
                let segments = lagging.names("segments");
                assert!(segments.contains(&"spare.log".to_owned()));
            }
        }
        // Nothing is left to abort, whether or not the caller asks.
        if room % 2 == 0 {
            let abort = lagging.copy.journal.abort_installation(ticket);
            assert_eq!(drive(&mut lagging.controller, abort).unwrap(), ticket);
        }
        let driver = &mut lagging.copy.driver;
        driver.suspend_installation(ticket, LAPSED).unwrap();
    }
    assert_eq!(steps, ["begin", "chunk", "finish", "range"].into());
}

#[test]
fn a_running_copy_without_room_keeps_its_log_and_catches_up_later() {
    fill_up(Policy::Dedup, Origin::Normal, io::ErrorKind::StorageFull);
    fill_up(Policy::Delay, Origin::Normal, io::ErrorKind::QuotaExceeded);
}

#[test]
fn a_restarted_copy_without_room_keeps_its_log_and_catches_up_later() {
    let error = io::ErrorKind::StorageFull;
    fill_up(Policy::Plain, Origin::Installing, error);
}

/// Everything `memory` still has.
pub(super) fn take_all(memory: &crate::memory::Owner) -> Vec<crate::memory::Charge> {
    let mut taken = Vec::new();
    for bytes in (0..=20).rev().map(|shift| 1 << shift) {
        while let Ok(charge) = memory.try_charge(bytes) {
            taken.push(charge);
        }
    }
    taken
}

/// Lack of memory changes nothing: the same step works once there is some.
#[test]
fn a_step_without_memory_waits_and_goes_on() {
    for (policy, origin) in [
        (Policy::Dedup, Origin::Normal),
        (Policy::Delay, Origin::Normal),
        (Policy::Plain, Origin::Installing),
    ] {
        let offer = Offer::of(policy);
        let mut lagging = Lagging::new(origin, &offer);
        let serving = (origin == Origin::Normal).then(|| Serving::of(&lagging.copy));
        let before = lagging.copy.driver.begin_validation().ok();
        let ticket = lagging.accept(&offer, offer.end());
        let Lagging {
            controller,
            copy: Replica { journal, .. },
            memory,
            ..
        } = &mut lagging;

        let taken = take_all(memory);
        let begun = drive(controller, journal.begin_installation(ticket, physical()));
        assert!(matches!(begun, Err(JournalError::WouldBlock)), "{begun:?}");
        drop(taken);
        lagging.assert_unchanged();
        assert_eq!(serving.is_some(), before.is_some());
        if let Some((serving, validation)) = serving.zip(before) {
            assert_eq!(Serving::of(&lagging.copy), serving);
            // The owner still validates the primary's next operation.
            let journal = &mut lagging.copy.journal;
            let mut buffer = journal.lease_append_buffer().unwrap();
            buffer.push(offer.log[OWN].operation()).unwrap();
            let validated = journal.validate_append(validation, buffer);
            drive(&mut lagging.controller, validated).unwrap();
        }

        let Lagging {
            controller,
            copy: Replica {
                journal, driver, ..
            },
            memory,
            ..
        } = &mut lagging;
        let begun = drive(controller, journal.begin_installation(ticket, physical()));
        assert_eq!(begun.unwrap().unwrap(), ticket);
        let buffers: Vec<_> = offer
            .retained(offer.end())
            .chunks(2)
            .map(|operations| {
                let mut buffer = journal.lease_append_buffer().unwrap();
                for stored in operations {
                    buffer.push(stored.operation()).unwrap();
                }
                buffer
            })
            .collect();
        let taken = take_all(memory);
        let received = drive(controller, journal.install_range(ticket, 0, &offer.image));
        assert!(
            matches!(received, Err(JournalError::WouldBlock)),
            "{received:?}"
        );
        assert!(!journal.is_faulted());
        drop(taken);
        let received = drive(controller, journal.install_range(ticket, 0, &offer.image));
        let revision = received.unwrap().unwrap().revision;
        assert_eq!(revision, Some(offer.anchor.position.op.0));

        // The rest needs no more memory than it holds.
        let taken = take_all(memory);
        for buffer in buffers {
            let chunk = drive(controller, journal.install_chunk(ticket, buffer));
            let chunk = chunk.unwrap().unwrap();
            driver.validate_install_suffix(chunk.prepared()).unwrap();
        }
        let installed = drive(controller, journal.finish_installation(ticket));
        lagging.activate(&offer, &installed.unwrap().unwrap());
        drop(taken);
    }
}
