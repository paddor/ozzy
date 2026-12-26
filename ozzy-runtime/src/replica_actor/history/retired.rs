//! History a source retired: boundary notices, and the requests that met one.

use super::{
    ActorError, Duration, FetchOps, FetchPurpose, HistoryReason, NodeId, PendingIo, Prefix,
    ReplicaActor, Scope, SendClass, TransferPurpose, wire,
};

impl ReplicaActor {
    pub(in crate::replica_actor) fn complete_retired_lookup(
        &mut self,
        positions: &crate::replica_journal::ReplicationPositions,
        to: NodeId,
        request: FetchOps,
    ) -> Result<(), ActorError> {
        let current = self.driver.normal().is_some_and(|normal| {
            positions.cover(request.source, normal.snapshot().journal.durable)
        });
        if !self.application_ready()
            || positions.ticket.scope() != self.driver.scope()
            || request.scope != self.driver.scope()
            || self.configuration.primary(request.scope.view) != self.local
            || !current
        {
            return Ok(());
        }
        let retired = request.predecessor.op < positions.retained_predecessor.op;
        match positions.positions[0] {
            // A position not read is no evidence either way.
            None if !retired => return Ok(()),
            Some(held) if !retired && held == request.predecessor => {}
            // A retired predecessor, or another prefix at its op: name the
            // boundary to rescan from.
            _ => {
                return self.notify_retired(
                    to,
                    request.scope,
                    wire::HistoryFence::Fetch(request.request_id),
                    positions.retained_predecessor,
                );
            }
        }
        let Some(buffer) = self.buffer.take() else {
            return Ok(());
        };
        self.pending = Some(PendingIo::Fetch(
            self.journal
                .fetch_history(request, buffer)
                .map_err(|rejected| rejected.reason)?,
            FetchPurpose::Serve(to),
        ));
        Ok(())
    }

    pub(in crate::replica_actor) fn notify_retired(
        &mut self,
        to: NodeId,
        scope: Scope,
        fence: wire::HistoryFence,
        before: Prefix,
    ) -> Result<(), ActorError> {
        let Some(session) = self.session(to) else {
            return Ok(());
        };
        let encoded = wire::encode_history_retired(
            self.local,
            session,
            wire::HistoryRetired {
                scope,
                fence,
                before,
            },
            &mut self.link.metadata,
            self.link.wire_limits,
        )?;
        self.link.offer_control(to, SendClass::Control, encoded)
    }

    pub(in crate::replica_actor) fn receive_retired(
        &mut self,
        from: NodeId,
        notice: wire::HistoryRetired,
        now: Duration,
    ) -> Result<(), ActorError> {
        if notice.scope != self.driver.scope() {
            return Ok(());
        }
        let behind = match notice.fence {
            wire::HistoryFence::Receive(epoch) => {
                let told = from == self.configuration.primary(notice.scope.view)
                    && self.work.receive.ledger.report().channel.epoch == epoch;
                let accepted = (self.driver.normal().filter(|_| told))
                    .map(|normal| normal.snapshot().accepted.op);
                let behind = accepted.is_some_and(|accepted| accepted < notice.before.op);
                if accepted.is_some() && !behind && !self.work.receive_has_work() {
                    // The primary retired only what this backup holds, but with
                    // it the base of its channel. A new one starts later.
                    self.retract_received(now)?;
                }
                behind
            }
            wire::HistoryFence::Fetch(id) => self.retired_transfer(from, id, notice)?,
        };
        if behind && self.primary() == self.local {
            // Nobody offers a checkpoint to the primary of the view.
            self.catch_up.withdraw();
            self.ingress.close();
        } else if behind {
            let timing = &self.config.timing;
            self.catch_up
                .fell_behind(notice.scope, notice.before.op, timing, now);
        }
        if self.catch_up.relies_on_primary() {
            self.driver.observe_primary(from, notice.scope, now)?;
        }
        Ok(())
    }

    /// The donor retired history that transfer `id` asked for. A lookup scans
    /// on from the boundary, or bridges it, or goes without a proof. `true`
    /// when an installation or a running copy fell behind.
    fn retired_transfer(
        &mut self,
        from: NodeId,
        id: ozzy_proto::RequestId,
        notice: wire::HistoryRetired,
    ) -> Result<bool, ActorError> {
        let Some(transfer) = self.transfer.filter(|transfer| {
            transfer.request.request_id == id
                && transfer.request.scope == notice.scope
                && transfer.request.source.voter == from
        }) else {
            return Ok(false);
        };
        if notice.before.op > transfer.request.source.accepted.op
            && !matches!(transfer.purpose, TransferPurpose::Tail)
        {
            // The view went on without this copy, and the source retired all
            // that the view started with. Only a checkpoint bridges that gap.
            return Ok(self.primary() != self.local);
        }
        let TransferPurpose::Lookup { op, .. } = transfer.purpose else {
            return self.retired_other(&transfer, notice);
        };
        if notice.before.op <= transfer.request.predecessor.op {
            // The source does not hold the expected prefix a lookup started
            // from. Rescan from its boundary; the digest found there is
            // evidence once the scan reaches the tail.
            if notice.before != transfer.request.predecessor {
                self.lookup.scan.restart();
                self.start_transfer(
                    notice.scope,
                    transfer.request.source,
                    notice.before,
                    TransferPurpose::Lookup {
                        op,
                        found: (op == notice.before.op).then_some(notice.before),
                    },
                )?;
            }
            return Ok(false);
        }
        if op >= notice.before.op {
            if notice.before.op == transfer.request.source.accepted.op {
                if notice.before == transfer.request.source.accepted {
                    self.lookup
                        .verified(transfer.request.source, notice.before)?;
                    self.transfer = None;
                }
                return Ok(false);
            }
            // The boundary is only a scan starting point. No digest
            // enters election evidence until the exact tail verifies.
            self.lookup.scan.restart();
            self.start_transfer(
                notice.scope,
                transfer.request.source,
                notice.before,
                TransferPurpose::Lookup {
                    op,
                    found: (op == notice.before.op).then_some(notice.before),
                },
            )?;
        } else if self.lookup.bridge.is_some() || self.pin.reaches(notice.before.op) {
            self.bridge_or_retire(transfer.request.source, op, notice.before);
            self.transfer = None;
        } else {
            // This copy cannot install that log, whatever others prove about
            // it. The election does not depend on that.
            self.lookup.retire(transfer.request.source, op);
            self.transfer = None;
        }
        Ok(false)
    }

    /// A notice for a transfer that is no lookup. A primary that would not
    /// serve the end of its log to this backup leads again and sends the
    /// rest itself, unless it retired what follows this backup's log.
    fn retired_other(
        &mut self,
        transfer: &super::Transfer,
        notice: wire::HistoryRetired,
    ) -> Result<bool, ActorError> {
        if let TransferPurpose::Install = transfer.purpose {
            return self.retired_install(transfer.request, notice);
        }
        self.transfer = None;
        self.tail_refused = Some(transfer.request.source);
        let accepted = self
            .driver
            .normal()
            .map(|normal| normal.snapshot().accepted);
        Ok(accepted.is_some_and(|accepted| accepted.op < notice.before.op))
    }

    /// The source retired history that installation `request` asked for. A
    /// backup stages from its own commit, which no lookup checked, so other
    /// history there contradicts that commit. A retired start is proved
    /// through the local copy, as a lookup would; staging then reads that
    /// prefix locally. `true` when this copy fell behind.
    fn retired_install(
        &mut self,
        request: FetchOps,
        notice: wire::HistoryRetired,
    ) -> Result<bool, ActorError> {
        if notice.before.op <= request.predecessor.op {
            if notice.before != request.predecessor {
                return Err(ActorError::history(HistoryReason::Transfer));
            }
            return Ok(false);
        }
        let Some(ticket) = self.driver.installation_ticket() else {
            return Ok(false);
        };
        if self.lookup.contradicted(request.source) {
            // Its checkpoint would replace the log of a backup as a whole. A
            // primary has nothing to expect from it.
            return Ok(self.primary() != self.local);
        }
        // No local log leads to the history after a checkpoint.
        let covered = ticket.anchor().is_none() && self.pin.reaches(notice.before.op);
        if !covered
            || self
                .lookup
                .unavailable(request.source, request.predecessor.op)
        {
            return Ok(true);
        }
        self.bridge_or_retire(request.source, request.predecessor.op, notice.before);
        self.transfer = None;
        Ok(false)
    }
}
