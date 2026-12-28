//! The primary whose checkpoint and log a copy installs.

use super::*;

/// A primary and the backup that keeps up with it.
pub(super) struct Primary {
    controller: Controller,
    copies: [Replica; 2],
    policy: Policy,
    log: Vec<Stored>,
    records: u64,
    ids: u8,
}

impl Primary {
    pub(super) fn new(policy: Policy) -> Self {
        let (mut controller, io) = setup();
        let copies = [0, 1].map(|index| {
            open_replica(&mut controller, io.clone(), index, policy.configured(index))
        });
        let mut primary = Self {
            controller,
            copies,
            policy,
            log: Vec::new(),
            records: 0,
            ids: 80,
        };
        primary.store(writer_bodies(&primary.copies[0]));
        primary
    }

    /// Retire everything so far and go on. A call after another offers a later
    /// checkpoint, whose predecessor the earlier offer ends with or before.
    /// Held records keep their segment, so `Policy::Delay` offers only once.
    pub(super) fn offer(&mut self) -> Offer {
        self.confirm_record();
        let predecessor = self.retire();
        let checkpoint = self.end();
        let committed = self.confirm_record();
        let before = self.state();
        let end = self.record();

        let requester = NodeId::from_bytes([3; 16]);
        let nonce = RequestId::from_bytes([9; 16]);
        let copy = &mut self.copies[0];
        let normal = copy.driver.normal().unwrap();
        let response = normal.recovery_response(nonce).unwrap();
        let pin = copy.journal.pin_recovery(requester, response);
        let pin = drive(&mut self.controller, pin).unwrap();
        let offered = pin.response().primary.unwrap();
        assert_eq!((offered.committed, offered.accepted), (committed, end));
        let anchor = offered.checkpoint.unwrap();
        assert_eq!(anchor.predecessor, predecessor);
        assert_eq!(anchor.position, checkpoint);
        let mut image = Vec::new();
        while (image.len() as u64) < anchor.state_bytes {
            let request = CheckpointRequest {
                scope: response.scope,
                request_id: RequestId::from_bytes([64; 16]),
                nonce,
                source: pin.source(),
                offset: image.len() as u64,
                max_bytes: 4096,
            };
            let work = copy
                .journal
                .prepare_checkpoint_read(pin, request, usize::MAX);
            let done = drive(&mut self.controller, work.unwrap().read());
            let chunk = copy.journal.complete_checkpoint_read(done).unwrap();
            image.extend_from_slice(&chunk.bytes);
        }
        copy.journal.release_recovery(pin).unwrap();
        self.confirm();
        Offer {
            policy: self.policy,
            log: self.log.clone(),
            committed,
            anchor,
            image,
            states: [before, self.state()],
            serving: Serving::of(&self.copies[0]),
        }
    }

    /// Retire what comes before a new segment, and put one more record into
    /// the checkpoint. Return the end of what is gone.
    fn retire(&mut self) -> Prefix {
        for copy in &mut self.copies {
            let roll = copy.journal.begin_roll(8).unwrap();
            let done = drive(&mut self.controller, roll.publish());
            copy.journal.complete_roll(done).unwrap();
        }
        let predecessor = self.end();
        let low = match self.policy {
            Policy::Dedup => self.records,
            Policy::Plain | Policy::Delay => 0,
        };
        let retained = active_operation(&self.copies[0].journal);
        let id = OperationId::from_bytes(self.id());
        let journal = &mut self.copies[0].journal;
        let trim = journal.retention_proposal(PARTITION, Offset::new(low), retained, id);
        let trim = trim.unwrap().unwrap();
        let bodies = trim.bodies().map(|(kind, bytes)| (kind, bytes.to_vec()));
        self.store(bodies.collect());
        self.confirm();
        self.confirm_record();
        let budget = ozzy_journal_segment::RetirementBudget {
            max_segments: 1,
            max_read_bytes: 32768,
        };
        let id = CheckpointId::from_bytes(self.id());
        let Replica {
            journal, driver, ..
        } = &mut self.copies[0];
        let ticket = driver.begin_validation().unwrap();
        let retirement = journal.retire_confirmed_history(ticket, id, budget);
        let retired = drive(&mut self.controller, retirement).unwrap();
        assert_eq!(retired.unreferenced_segment_ids.len(), 1);
        predecessor
    }

    fn confirm_record(&mut self) -> Prefix {
        let end = self.record();
        self.confirm();
        end
    }

    fn record(&mut self) -> Prefix {
        let body = self.policy.body(self.records);
        self.records += 1;
        self.store(vec![body]);
        self.end()
    }

    fn store(&mut self, bodies: Vec<Body>) {
        for copy in &mut self.copies {
            store(&mut self.controller, copy, &bodies);
        }
        for body in bodies {
            let previous = self.log.last().map_or(Prefix::GENESIS, |last| last.end);
            let end = Prefix {
                op: OpNumber(previous.op.0 + 1),
                digest: logical_operation_digest(&operation(&body, previous)),
            };
            self.log.push(Stored {
                body,
                previous,
                end,
            });
        }
    }

    fn confirm(&mut self) {
        let end = self.end();
        let [primary, backup] = &mut self.copies;
        confirm(primary, backup);
        commit(backup, end);
        assert_eq!(primary.driver.normal().unwrap().snapshot().committed, end);
    }

    fn end(&self) -> Prefix {
        self.log.last().unwrap().end
    }

    fn state(&self) -> CanonicalState {
        self.copies[0].journal.images().unwrap().committed().clone()
    }

    fn id(&mut self) -> [u8; 16] {
        self.ids += 1;
        [self.ids; 16]
    }
}
