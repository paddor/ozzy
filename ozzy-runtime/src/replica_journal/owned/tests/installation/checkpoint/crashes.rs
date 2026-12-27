//! A crash at every file operation of an installation.

use super::*;
use ozzy_io::simulation::Image;

/// What a crash before each file operation of `future` leaves on the device,
/// and what is there after the last one. Those that change nothing make no
/// difference.
fn images<T>(controller: &mut Controller, future: impl Future<Output = T>) -> (T, Vec<Image>) {
    let mut future = std::pin::pin!(future);
    let mut images = Vec::new();
    for _ in 0..10_000 {
        if let Poll::Ready(result) = poll(future.as_mut()) {
            images.push(controller.image().clone());
            return (result, images);
        }
        if let Some(&(job, _)) = controller.jobs().first() {
            let operation = controller.operation(job).unwrap().unprotected();
            if !matches!(
                operation,
                Operation::Read { .. }
                    | Operation::Metadata { .. }
                    | Operation::FreeSpace { .. }
                    | Operation::OpenDirectory { .. }
                    | Operation::ReadDirectory { .. }
                    | Operation::ReadDirectoryPage { .. }
                    | Operation::Close { .. }
                    | Operation::Open {
                        mode: ozzy_io::OpenMode::Read | ozzy_io::OpenMode::ReadWrite,
                        ..
                    }
            ) {
                images.push(controller.image().clone());
            }
            controller.execute(job, Effect::Normal).unwrap();
            controller.deliver(job).unwrap();
        }
    }
    panic!("the installation must finish")
}

/// Take the checkpoint after every possible crash.
fn survive(policy: Policy, origin: Origin) {
    let offer = Offer::of(policy);
    let mut lagging = Lagging::new(origin, &offer);
    let ticket = lagging.accept(&offer, offer.end());
    let old = lagging.old.clone();
    let config = lagging.copy.config.clone();
    let Replica {
        journal, driver, ..
    } = &mut lagging.copy;
    let installation = Box::pin(install(journal, driver, &offer, &ticket));
    let (installed, images) = images(&mut lagging.controller, installation);
    installed.unwrap().unwrap();
    let new = selection(journal);
    assert_ne!(new.accepted, old.accepted);

    let mut published = [false; 2];
    let count = images.len();
    assert!(count > 40, "{count}");
    for (cut, image) in images.into_iter().enumerate() {
        for power_loss in [false, true] {
            let (controller, _) = setup_image(image.clone());
            let image = controller.crash(power_loss).unwrap().0;
            let device = setup_image(image);
            let mut lagging = Lagging::restart(device, config.clone(), &offer, Duration::ZERO);
            // Only the writer that opened it is new.
            let found = Selection {
                generation: JournalGeneration(0),
                ..lagging.old.clone()
            };
            let same = |selection: &Selection| Selection {
                generation: JournalGeneration(0),
                ..selection.clone()
            };
            let published = &mut published[usize::from(power_loss)];
            if found == same(&new) {
                *published = true;
                lagging.rejoin(&offer);
            } else {
                assert_eq!(found, same(&old), "cut {cut}");
                assert!(!*published, "cut {cut}");
                if cut % 4 == 0 || cut + 8 > count {
                    lagging.catch_up(&offer);
                }
            }
        }
    }
    assert_eq!(published, [true; 2]);
}

impl Lagging {
    /// Finish the installation of the view that this copy was in.
    fn rejoin(&mut self, offer: &Offer) {
        let ticket = self.installing.unwrap();
        let Self {
            controller,
            copy: Replica {
                journal, driver, ..
            },
            ..
        } = self;
        let through = ticket.accepted().op.0 as usize;
        for stored in &offer.log[ticket.retained().op.0 as usize..through] {
            let mut buffer = journal.lease_append_buffer().unwrap();
            buffer.push(stored.operation()).unwrap();
            let chunk = drive(controller, journal.install_chunk(ticket, buffer));
            let chunk = chunk.unwrap().unwrap();
            driver.validate_install_suffix(chunk.prepared()).unwrap();
        }
        let installed = drive(controller, journal.finish_installation(ticket));
        self.activate(offer, &installed.unwrap().unwrap());
    }
}

#[test]
fn a_running_copy_restarts_with_the_old_log_or_the_new_one() {
    survive(Policy::Dedup, Origin::Normal);
}

#[test]
fn a_copy_that_restarts_again_has_the_old_log_or_the_new_one() {
    survive(Policy::Delay, Origin::Installing);
}

/// A command whose caller goes away leaves its file operation behind. The
/// owner does nothing more until the store is opened again.
#[test]
fn a_command_without_its_caller_ends_the_owner() {
    let offer = Offer::of(Policy::Plain);
    for step in ["begin", "range", "chunk", "finish", "abort"] {
        let mut lagging = Lagging::new(Origin::Normal, &offer);
        let ticket = lagging.accept(&offer, offer.end());
        let old = lagging.old.clone();
        let Lagging {
            controller,
            copy: Replica {
                journal, driver, ..
            },
            ..
        } = &mut lagging;
        match step {
            "begin" => {}
            "finish" | "abort" => {
                let staged = Box::pin(stage(journal, driver, &offer, &ticket));
                assert_eq!(drive(controller, staged).unwrap(), Ok(()));
            }
            _ => {
                let begun = journal.begin_installation(ticket, physical());
                drive(controller, begun).unwrap().unwrap();
            }
        }
        let left = match step {
            "begin" => leave(journal.begin_installation(ticket, physical())),
            "range" => leave(journal.install_range(ticket, 0, &offer.image)),
            "chunk" => {
                let mut buffer = journal.lease_append_buffer().unwrap();
                for stored in offer.retained(offer.end()) {
                    buffer.push(stored.operation()).unwrap();
                }
                leave(journal.install_chunk(ticket, buffer))
            }
            "finish" => leave(journal.finish_installation(ticket)),
            _ => leave(journal.abort_installation(ticket)),
        };
        assert!(left && !controller.jobs().is_empty(), "{step}");
        assert!(journal.is_faulted(), "{step}");
        let Lagging {
            controller,
            io,
            copy,
            ..
        } = lagging;
        drop(copy.journal);
        let device = (controller, io);
        let mut lagging = Lagging::restart(device, copy.config, &offer, Duration::ZERO);
        assert_eq!(lagging.old.segments, old.segments, "{step}");
        assert_eq!(lagging.old.accepted, old.accepted, "{step}");
        lagging.catch_up(&offer);
    }
}

/// Whether `command` had to wait when its caller went away.
fn leave<T>(command: impl Future<Output = T>) -> bool {
    poll(std::pin::pin!(command)).is_pending()
}
