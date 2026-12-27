//! Source-anchored streaming: bounded selection cache, one transfer, one arena.

mod bridge;
mod retired;
mod tail;

use crate::replica_actor::HistoryReason;
use ozzy_replication::wire::{FetchOps, OpsBatch};
use ozzy_replication::{Digest, HistoryEvidence, OpNumber, ViewChange};

use super::deadline::Earliest;
use super::io::FetchPurpose;
use super::{
    ActorError, AppendBuffer, Bytes, Duration, LogSource, Message, NodeId, PendingIo, Prefix,
    ReplicaActor, Scope, SendClass, wire,
};
use crate::replica_journal::FetchedHistory;

#[derive(Debug, Default)]
pub(super) struct Lookup {
    scope: Option<Scope>,
    entries: [Option<(LogSource, Prefix)>; 6],
    /// Prefixes a scan verified on its way to the one it was for.
    passed: [Option<(LogSource, Prefix)>; 8],
    /// What the running lookup scan has passed so far.
    scan: Passed,
    /// Prefixes nothing can prove in a source, at most the six it may need.
    unavailable: [Option<(LogSource, OpNumber)>; 6],
    /// A source whose log differs from the boundary it named itself. Nothing
    /// it says counts, not even that it retired something.
    contradicted: Option<LogSource>,
    bridge: Option<bridge::Bridge>,
    compatible: Option<bridge::Overlap>,
}

impl Lookup {
    pub(super) fn reset_scope(&mut self, scope: Scope) {
        if self.scope != Some(scope) {
            self.scope = Some(scope);
            self.entries.fill(None);
            self.passed.fill(None);
            self.scan = Passed::default();
            self.unavailable.fill(None);
            self.contradicted = None;
            self.bridge = None;
            self.compatible = None;
        }
    }

    pub(super) fn get(&self, source: LogSource, op: OpNumber) -> Option<Digest> {
        self.entries
            .iter()
            .chain(&self.passed)
            .flatten()
            .find_map(|&(key, prefix)| (key == source && prefix.op == op).then_some(prefix.digest))
    }

    /// What is known about `op` in `source`. `None` until a lookup ends.
    pub(super) fn evidence(&self, source: LogSource, op: OpNumber) -> Option<HistoryEvidence> {
        let digest = self.get(source, op).map(HistoryEvidence::Digest);
        digest.or_else(|| {
            self.unavailable(source, op)
                .then_some(HistoryEvidence::Retired)
        })
    }

    /// Add the prefixes the finished scan of `source` passed. Selection
    /// checks one source, so another one's are dropped; past the slots,
    /// extras are.
    fn remember(&mut self, source: LogSource) {
        if self.passed.iter().flatten().any(|(key, _)| *key != source) {
            self.passed.fill(None);
        }
        let found = self.scan.found;
        for prefix in found.iter().flatten() {
            if self.get(source, prefix.op).is_some() {
                continue;
            }
            let Some(slot) = self.passed.iter_mut().find(|slot| slot.is_none()) else {
                return;
            };
            *slot = Some((source, *prefix));
        }
    }

    pub(super) fn unavailable(&self, source: LogSource, op: OpNumber) -> bool {
        self.unavailable.contains(&Some((source, op)))
    }

    /// Whether `source` differs from the boundary it named itself.
    pub(super) fn contradicted(&self, source: LogSource) -> bool {
        self.contradicted == Some(source)
    }

    fn retire(&mut self, source: LogSource, op: OpNumber) {
        let other = |&(key, _): &(LogSource, OpNumber)| key != source;
        if self.unavailable.iter().flatten().any(other) {
            self.unavailable.fill(None);
        }
        if !self.unavailable(source, op)
            && let Some(slot) = self.unavailable.iter_mut().find(|slot| slot.is_none())
        {
            *slot = Some((source, op));
        }
    }

    pub(super) fn insert(&mut self, source: LogSource, prefix: Prefix) -> Result<(), ActorError> {
        // A newly arrived report may select a different donor. Each selection
        // needs at most six prefixes, all from one exact source, not six per
        // donor. An installation needs one at a time, but another each time
        // the source retired more, so the oldest makes room.
        if self.entries.iter().flatten().any(|(key, _)| *key != source) {
            self.entries.fill(None);
        }
        if let Some(digest) = self.get(source, prefix.op) {
            return if digest == prefix.digest {
                Ok(())
            } else {
                Err(ActorError::history(HistoryReason::Lookup))
            };
        }
        self.entries.rotate_right(1);
        self.entries[0] = Some((source, prefix));
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum TransferPurpose {
    // A candidate digest is not usable until this scan reaches the source tail.
    Lookup {
        op: OpNumber,
        found: Option<Prefix>,
    },
    Install,
    /// A normal backup takes the end of a resumed primary's log.
    Tail,
}

/// Other prefixes the election may check, which a lookup scan records as it
/// passes them. A lagging copy checks its own commit and accept, both far
/// behind the tail; one scan then verifies both.
#[derive(Debug, Default)]
struct Passed {
    wanted: [Option<OpNumber>; 8],
    found: [Option<Prefix>; 8],
}

impl Passed {
    const fn new(wanted: [Option<OpNumber>; 8]) -> Self {
        Self {
            wanted,
            found: [None; 8],
        }
    }

    /// Keep the wants for a scan that starts over.
    const fn restart(&mut self) {
        self.found = [None; 8];
    }

    fn observe(&mut self, prefix: Prefix) {
        for (wanted, found) in self.wanted.iter().zip(&mut self.found) {
            if *wanted == Some(prefix.op) {
                *found = Some(prefix);
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Transfer {
    pub request: FetchOps,
    pub purpose: TransferPurpose,
    retry_at: Duration,
}

impl Transfer {
    /// The same request, not before `retry_at`.
    pub(super) const fn again(self, retry_at: Duration) -> Self {
        Self { retry_at, ..self }
    }

    /// Add its next retry.
    pub(super) fn deadlines(&self, next: Earliest) -> Earliest {
        next.at(self.retry_at)
    }
}

impl ReplicaActor {
    pub(super) fn complete_position(
        &mut self,
        position: &crate::replica_journal::HistoryPosition,
    ) -> Result<(), ActorError> {
        if let Some(prefix) = position.position {
            self.lookup.verified(position.source, prefix)?;
        } else if position.op < position.retained_predecessor.op {
            self.bridge_or_retire(position.source, position.op, position.retained_predecessor);
        } else {
            return Err(ActorError::history(HistoryReason::Lookup));
        }
        Ok(())
    }

    /// Look up the digest of `op` in `source`: from the journal when it is the
    /// pinned local source, otherwise through a lookup transfer. `reason`
    /// names the failure when a local source is not pinned.
    ///
    /// A remote lookup starts at `expected`, the prefix the caller checks. A
    /// source that holds it proves it by a short chain to its tail; one that
    /// does not answers with its retained boundary, and the scan restarts
    /// there. Without `expected` the scan starts at genesis.
    pub(super) fn lookup_history(
        &mut self,
        source: LogSource,
        op: OpNumber,
        expected: Option<Prefix>,
        reason: HistoryReason,
    ) -> Result<(), ActorError> {
        if source.voter != self.local {
            let start = expected.filter(|start| start.op == op && op < source.accepted.op);
            let purpose = TransferPurpose::Lookup { op, found: start };
            let wanted = self.driver.election().map(ViewChange::lookup_ops);
            self.lookup.scan = Passed::new(wanted.unwrap_or_default());
            let predecessor = start.unwrap_or(Prefix::GENESIS);
            return self.start_transfer(self.driver.scope(), source, predecessor, purpose);
        }
        if self.pin.held() != Some(source) {
            return Err(ActorError::history(reason));
        }
        self.pending = Some(PendingIo::Position(
            self.journal.history_position(source, op)?,
        ));
        Ok(())
    }

    /// Fetch from `source` after `predecessor`; the first request goes out
    /// on the next retry turn.
    pub(super) fn start_transfer(
        &mut self,
        scope: Scope,
        source: LogSource,
        predecessor: Prefix,
        purpose: TransferPurpose,
    ) -> Result<(), ActorError> {
        self.transfer = Some(Transfer {
            request: FetchOps {
                scope,
                request_id: self.ids.request()?,
                source,
                predecessor,
                max_operations: u32::try_from(self.config.transfer.max_operations)
                    .map_err(|_| ActorError::Limits)?,
                max_body_bytes: u32::try_from(self.config.transfer.max_body_bytes)
                    .map_err(|_| ActorError::Limits)?,
            },
            purpose,
            retry_at: Duration::ZERO,
        });
        Ok(())
    }

    pub(super) fn retry_transfer(&mut self, now: Duration) -> Result<(), ActorError> {
        let Some(transfer) = &mut self.transfer else {
            return Ok(());
        };
        if now < transfer.retry_at {
            return Ok(());
        }
        let request = transfer.request;
        // Selection-only lookup from an abandoned view supplies no new evidence.
        // Staging abort is scheduled separately, after admitted disk work settles.
        if matches!(
            transfer.purpose,
            TransferPurpose::Lookup { .. } | TransferPurpose::Tail
        ) && request.scope != self.driver.scope()
        {
            self.transfer = None;
            return Ok(());
        }
        if request.source.voter == self.local {
            if self.pending.is_none() {
                let buffer = self
                    .buffer
                    .take()
                    .ok_or_else(|| ActorError::history(HistoryReason::BufferUnavailable))?;
                self.pending = Some(PendingIo::Fetch(
                    self.journal
                        .fetch_history(request, buffer)
                        .map_err(|rejected| rejected.reason)?,
                    FetchPurpose::Install,
                ));
            }
        } else {
            transfer.retry_at = now.saturating_add(self.config.timing.retransmit);
            let Some(session) = self.session(request.source.voter) else {
                return Ok(());
            };
            let encoded = wire::encode_fetch(
                self.local,
                session,
                request,
                &mut self.link.metadata,
                self.link.wire_limits,
            )?;
            self.link
                .offer_control(request.source.voter, SendClass::Data, encoded)?;
        }
        Ok(())
    }

    pub(super) fn serve(&mut self, from: NodeId, request: FetchOps) -> Result<(), ActorError> {
        if self.queue_recovery_fetch(from, request) {
            return Ok(());
        }
        // A peer with other limits in its configuration may ask for more than
        // one transfer of this broker holds.
        if request.max_operations as usize > self.config.transfer.max_operations
            || request.max_body_bytes as usize > self.config.transfer.max_body_bytes
        {
            return Ok(());
        }
        // Reader/lookup work can own the journal without an actor pending action.
        // The requester retains this addressed request and retries after pressure.
        if self.journal.available_command_slots() == 0 || self.pending.is_some() {
            if let Some(donors) = &mut self.donors {
                donors.missed = Some((from, request));
            }
            return Ok(());
        }
        // A leader answers from its log for any source this log continues, such
        // as the one of its incarnation before a clean stop.
        if self.pin.held() != Some(request.source)
            && self.application_ready()
            && self.primary() == self.local
            && request.source.voter == self.local
            && request.scope == self.driver.scope()
            && !self.writes_unsettled()
        {
            self.pending = Some(PendingIo::RetiredLookup(
                self.journal.replication_positions(
                    self.driver.begin_validation()?,
                    [request.predecessor.op, request.source.accepted.op],
                )?,
                from,
                request,
            ));
            return Ok(());
        }
        if self.promise.is_some()
            || self.pin.held() != Some(request.source)
            || request.scope != self.journal_scope
        {
            return Ok(()); // No negative vote. Requester retains and retries its request.
        }
        let Some(buffer) = self.buffer.take() else {
            return Ok(());
        };
        self.pending = Some(PendingIo::Fetch(
            self.journal
                .fetch_history(request, buffer)
                .map_err(|rejected| rejected.reason)?,
            FetchPurpose::Serve(from),
        ));
        Ok(())
    }

    pub(super) fn send_ops(
        &mut self,
        to: NodeId,
        fetched: FetchedHistory,
    ) -> Result<(), ActorError> {
        if let Some(before) = fetched.retired_predecessor() {
            let request = fetched.request();
            self.recycle(fetched.into_buffer())?;
            return self.notify_retired(
                to,
                request.scope,
                wire::HistoryFence::Fetch(request.request_id),
                before,
            );
        }
        // A peer that takes less than the next operation gets nothing, and so
        // does one that asks while there is no memory.
        let Some(session) = self.session(to).filter(|_| !fetched.is_empty()) else {
            self.recycle(fetched.into_buffer())?;
            return Ok(()); // Requester will retry after its new link is ready.
        };
        let operations: smallvec::SmallVec<[_; super::MAX_TRANSFER_OPERATIONS]> =
            fetched.wire_operations().collect();
        // Only a replica that sends history needs this scratch, as large
        // as its largest batch so far.
        let bodies = fetched.buffer().body_bytes();
        if self.payload.len() < bodies {
            self.payload = vec![0; bodies];
        }
        let encoded = wire::encode_ops(
            wire::EncodeContext {
                sender: self.local,
                session,
                limits: self.link.wire_limits,
            },
            fetched.request(),
            &operations,
            &mut self.link.metadata,
            &mut self.payload,
        )?;
        let message = Message::multipart([
            Bytes::copy_from_slice(&encoded.header),
            Bytes::copy_from_slice(&self.link.metadata[..encoded.metadata_bytes]),
            Bytes::copy_from_slice(&self.payload[..encoded.payload_bytes]),
        ]);
        drop(operations);
        self.recycle(fetched.into_buffer())?;
        self.link.offer(to, SendClass::Data, message)
    }

    pub(super) fn receive_ops(
        &mut self,
        batch: &OpsBatch<'_>,
        now: Duration,
    ) -> Result<(), ActorError> {
        let Some(mut transfer) = self.transfer else {
            return Ok(());
        };
        if batch.validate_response(transfer.request).is_err() {
            return Ok(());
        }
        match &mut transfer.purpose {
            TransferPurpose::Lookup { op, found } => {
                if batch.scope() != self.driver.scope() {
                    return Ok(());
                }
                if batch.end().op > transfer.request.predecessor.op {
                    self.driver.history_progress(now)?;
                }
                for operation in batch.operations() {
                    if operation.prefix().op == *op {
                        *found = Some(operation.prefix());
                    }
                    self.lookup.scan.observe(operation.prefix());
                }
                if batch.end() == transfer.request.source.accepted {
                    self.lookup.verified(
                        batch.source(),
                        found.ok_or_else(|| ActorError::history(HistoryReason::Lookup))?,
                    )?;
                    self.lookup.remember(batch.source());
                    self.transfer = None;
                } else {
                    transfer.request.predecessor = batch.end();
                    transfer.request.request_id = self.ids.request()?;
                    transfer.retry_at = Duration::ZERO;
                    self.transfer = Some(transfer);
                }
            }
            TransferPurpose::Tail => self.receive_tail(batch, transfer.request, now)?,
            TransferPurpose::Install => {
                if self.pending.is_some() {
                    return Ok(());
                }
                let ticket = self
                    .driver
                    .installation_ticket()
                    .ok_or_else(|| ActorError::history(HistoryReason::Lookup))?;
                let bytes = batch.operations().map(|op| op.canonical().body.len()).sum();
                // Without room, keep the transfer request for retry after memory returns.
                let Some(mut buffer) = self.stage_arena(bytes)? else {
                    self.catch_up.short_of_memory();
                    return Ok(());
                };
                for operation in batch.operations() {
                    buffer.push(operation.canonical())?;
                }
                self.transfer = None;
                self.pending = Some(PendingIo::Chunk(
                    self.journal
                        .install_chunk(ticket, buffer)
                        .map_err(|rejected| rejected.reason)?,
                ));
            }
        }
        Ok(())
    }

    pub(super) fn recycle(&mut self, mut buffer: AppendBuffer) -> Result<(), ActorError> {
        buffer.clear();
        buffer.restore_allocator(self.history_allocator.as_ref())?;
        if self.buffer.is_none() {
            self.buffer = Some(buffer);
        } else if self.spare.is_none() {
            self.spare = Some(buffer);
        }
        // Otherwise a split received suffix leased one arena more than the
        // idle slots hold; dropping it returns that lease to the pool.
        Ok(())
    }

    /// Take the arena once it can stage `bytes`; otherwise leave it bound to
    /// its usual allocator for a retry.
    fn stage_arena(&mut self, bytes: usize) -> Result<Option<AppendBuffer>, ActorError> {
        let Some(buffer) = self.buffer.as_mut() else {
            return Ok(None);
        };
        if let Some(allocator) = &self.work.receive.allocator {
            buffer.bind_allocator(allocator)?;
        }
        if !buffer.reserve_incoming(bytes)? {
            buffer.restore_allocator(self.history_allocator.as_ref())?;
            return Ok(None);
        }
        Ok(self.buffer.take())
    }
}

#[cfg(test)]
mod tests;
