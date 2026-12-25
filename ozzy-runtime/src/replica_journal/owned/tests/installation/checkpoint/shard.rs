//! The commands of an installation as an actor gives them.

use super::no_room::take_all;
use super::*;
use crate::replica_journal::{JournalCompletion, ReplicaJournal, ShardJournalConfig, SubmitError};

struct Actor {
    controller: Controller,
    journal: ReplicaJournal,
    driver: ReplicaDriver,
    memory: crate::memory::Owner,
}

impl Actor {
    fn new(offer: &Offer) -> Self {
        let Lagging {
            controller,
            copy: Replica {
                journal, driver, ..
            },
            memory,
            ..
        } = Lagging::new(Origin::Normal, offer);
        let shard = ShardJournalConfig::default();
        Self {
            controller,
            journal: journal.into_shard_journal(shard, || 100).unwrap(),
            driver,
            memory,
        }
    }

    fn pump(&mut self) {
        let stopped = std::pin::pin!(self.journal.stopped());
        assert!(poll(stopped).is_pending(), "the owner goes on");
    }

    /// Let the owner work until `completion` is there and it is free again.
    fn complete<T>(&mut self, completion: JournalCompletion<T>) -> Result<T, JournalError> {
        let mut completion = std::pin::pin!(completion);
        for _ in 0..10_000 {
            self.pump();
            if let Poll::Ready(result) = poll(completion.as_mut()) {
                self.pump();
                return result;
            }
            for (job, _) in self.controller.jobs() {
                self.controller.execute(job, Effect::Normal).unwrap();
                self.controller.deliver(job).unwrap();
            }
        }
        panic!("the command must complete")
    }

    fn fill_device(&mut self) {
        let used = self.controller.image().used_space();
        self.controller.limit_space(Some(used));
    }

    /// Install `offer` on a device that is full from the step `full` on.
    /// Memory comes back only after each step that needs some was refused.
    fn install(
        &mut self,
        offer: &Offer,
        ticket: &InstallTicket,
        full: Refused,
    ) -> Result<InstalledJournal, Refused> {
        let taken = take_all(&self.memory);
        let begun = self
            .journal
            .begin_installation(*ticket, physical())
            .unwrap();
        let begun = self.complete(begun);
        assert!(matches!(begun, Err(JournalError::WouldBlock)), "{begun:?}");
        drop(taken);
        if full == "begin" {
            self.fill_device();
        }
        let begun = self
            .journal
            .begin_installation(*ticket, physical())
            .unwrap();
        self.complete(begun).unwrap().map_err(|_| "begin")?;

        let taken = take_all(&self.memory);
        let refused = self.journal.install_range(*ticket, 0, &offer.image);
        assert_eq!(refused.unwrap_err(), SubmitError::Full);
        drop(taken);
        if full == "range" {
            self.fill_device();
        }
        let received = self.journal.install_range(*ticket, 0, &offer.image);
        let received = self.complete(received.unwrap()).unwrap();
        let progress = received.map_err(|_| "range")?;
        assert_eq!(progress.through, offer.anchor.state_bytes);

        for stored in offer.retained(offer.end()) {
            let mut buffer = self.journal.lease_append_buffer().unwrap();
            buffer.push(stored.operation()).unwrap();
            if full == "chunk" && stored.end == offer.end() {
                self.fill_device();
            }
            let chunk = self.journal.install_chunk(*ticket, buffer).unwrap();
            let chunk = self.complete(chunk).unwrap().map_err(|_| "chunk")?;
            let prepared = chunk.prepared();
            self.driver.validate_install_suffix(prepared).unwrap();
        }
        if full == "finish" {
            self.fill_device();
        }
        let finished = self.journal.finish_installation(*ticket).unwrap();
        self.complete(finished).unwrap().map_err(|_| "finish")
    }
}

/// A caller that waits for memory would wait for good.
#[test]
fn a_range_above_the_memory_limit_fails() {
    let offer = Offer::of(Policy::Plain);
    let mut actor = Actor::new(&offer);
    let ticket = offer.accept(&mut actor.driver, offer.end(), 50);
    let begun = actor
        .journal
        .begin_installation(ticket, physical())
        .unwrap();
    actor.complete(begun).unwrap().unwrap();
    let range = vec![0; 2 * 1024 * 1024];
    let refused = actor.journal.install_range(ticket, 0, &range).unwrap();
    let both = async {
        let _ = actor.journal.stopped().await;
        refused.await
    };
    let refused = drive(&mut actor.controller, both);
    let error = refused.unwrap_err().to_string();
    assert_eq!(error, "no memory for a checkpoint range of 2097152 bytes");
}

/// One rule keeps the owner and the core in step: after no room nothing is
/// staged, and after a wait nothing changed.
#[test]
fn an_actor_installs_a_checkpoint_after_every_refusal() {
    let offer = Offer::of(Policy::Plain);
    let mut actor = Actor::new(&offer);
    for (full, generation) in ["begin", "range", "chunk", "finish"].into_iter().zip(50..) {
        let ticket = offer.accept(&mut actor.driver, offer.end(), generation);
        assert_eq!(actor.install(&offer, &ticket, full).unwrap_err(), full);
        actor.controller.limit_space(None);
        actor.driver.suspend_installation(ticket, LAPSED).unwrap();
    }
    let ticket = offer.accept(&mut actor.driver, offer.end(), 60);
    let installed = actor.install(&offer, &ticket, "").unwrap();
    let driver = &mut actor.driver;
    driver
        .complete_installation(ticket, installed.applied(), LAPSED)
        .unwrap();
    let scope = driver.scope();
    let committed = Control::Commit(Commit {
        scope,
        committed: offer.end(),
    });
    let primary = NodeId::from_bytes([1; 16]);
    driver.receive(primary, committed, LAPSED).unwrap();
    let activation = driver.begin_activation().unwrap();
    let activated = actor.journal.activate_installed(activation).unwrap();
    let activated = actor.complete(activated).unwrap();
    actor.driver.complete_activation(activated).unwrap();
}
