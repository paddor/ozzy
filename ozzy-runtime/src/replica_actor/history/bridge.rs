//! Retired ancestry is proved through another log that holds the source's
//! retained boundary: digests chain, so what precedes it there precedes it in
//! the source too.

use super::HistoryReason;
use super::{ActorError, LogSource, Lookup, OpNumber, Prefix, ReplicaActor};

/// A running proof that a prefix `source` retired lies in its history.
#[derive(Debug, Clone, Copy)]
pub(super) struct Bridge {
    source: LogSource,
    /// The retired position whose prefix is wanted.
    op: OpNumber,
    /// The retained boundary of `source`, by its own account until its exact
    /// tail verifies it.
    before: Prefix,
    /// Logs that may hold the boundary. The first is asked now.
    donors: [Option<LogSource>; 3],
    step: Step,
}

/// The digest a bridge looks up next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// The donor's at the boundary, which must be the source's own.
    Boundary,
    /// The donor's at the wanted position.
    Older,
    /// The source's at its boundary, with the wanted prefix found.
    Source(Prefix),
}

/// A log that shares the history of `source` through `through`.
#[derive(Debug, Clone, Copy)]
pub(super) struct Overlap {
    source: LogSource,
    donor: LogSource,
    through: Prefix,
}

impl Bridge {
    /// Ask the next donor; `false` after the last one.
    fn next_donor(&mut self) -> bool {
        self.donors.rotate_left(1);
        self.donors[2] = None;
        self.step = Step::Boundary;
        self.donors[0].is_some()
    }

    /// The log and position to look up next.
    fn wanted(&self) -> Option<(LogSource, OpNumber)> {
        let donor = self.donors[0]?;
        Some(match self.step {
            Step::Boundary => (donor, self.before.op),
            Step::Older => (donor, self.op),
            Step::Source(_) => (self.source, self.before.op),
        })
    }
}

impl Lookup {
    /// Both lookups must verify their complete source lineage. Two logs with
    /// the same digest at one position share everything before it.
    pub(super) fn verified(&mut self, source: LogSource, prefix: Prefix) -> Result<(), ActorError> {
        let Some(mut bridge) = self
            .bridge
            .filter(|bridge| bridge.wanted() == Some((source, prefix.op)))
        else {
            return self.insert(source, prefix);
        };
        match bridge.step {
            Step::Boundary | Step::Source(_) if prefix != bridge.before => {
                // A donor's uncertain tail may legitimately diverge. It is
                // not evidence for this prefix and cannot unlock selection.
                self.unproven();
                return Ok(());
            }
            Step::Boundary => bridge.step = Step::Older,
            Step::Older => bridge.step = Step::Source(prefix),
            Step::Source(older) => {
                self.bridge = None;
                self.compatible = bridge.donors[0].map(|donor| Overlap {
                    source,
                    donor,
                    through: bridge.before,
                });
                return self.insert(source, older);
            }
        }
        self.bridge = Some(bridge);
        Ok(())
    }

    /// The running lookup of a bridge found no proof. Another donor may. After
    /// the last one, the position counts as retired. A source that does not
    /// hold its own boundary is no evidence even for that.
    fn unproven(&mut self) {
        let Some(bridge) = &mut self.bridge else {
            return;
        };
        let Bridge {
            source, op, step, ..
        } = *bridge;
        if let Step::Source(_) = step {
            self.contradicted = Some(source);
        } else if bridge.next_donor() {
            return;
        } else {
            self.retire(source, op);
        }
        self.bridge = None;
    }

    /// The pinned log that holds what an installation of `selected` stages
    /// after `staged`, and the position through which it does.
    pub(in crate::replica_actor) fn compatible_local(
        &self,
        selected: LogSource,
        pinned: Option<LogSource>,
        staged: Prefix,
    ) -> Option<(LogSource, OpNumber)> {
        let overlap = self.compatible?;
        (overlap.source == selected
            && Some(overlap.donor) == pinned
            && staged.op < overlap.through.op)
            .then_some((overlap.donor, overlap.through.op))
    }
}

impl ReplicaActor {
    /// Prove the prefix at `op`, which `source` retired up to its boundary
    /// `before`, through the pinned log or a reported one. Proof attempts
    /// never nest: a running bridge starts over at a later boundary of its
    /// source, and any other lookup that expires ends that donor's turn.
    pub(super) fn bridge_or_retire(&mut self, source: LogSource, op: OpNumber, before: Prefix) {
        let op = match self.lookup.bridge.take() {
            // The boundary only grows, and no donor reaches past its tail, so
            // this ends.
            Some(bridge) if bridge.source == source && before.op > bridge.before.op => bridge.op,
            Some(bridge) => {
                self.lookup.bridge = Some(bridge);
                self.lookup.unproven();
                return;
            }
            None => op,
        };
        let election = self.driver.election();
        let reported = election.map(ozzy_replication::ViewChange::history_sources);
        let mut donors = [None; 3];
        let mut held = 0;
        for log in self
            .pin
            .held()
            .into_iter()
            .chain(reported.into_iter().flatten().flatten())
        {
            if log != source
                && log.accepted.op >= before.op
                && !donors.contains(&Some(log))
                && held < donors.len()
            {
                donors[held] = Some(log);
                held += 1;
            }
        }
        if held == 0 {
            self.lookup.retire(source, op);
            return;
        }
        self.lookup.bridge = Some(Bridge {
            source,
            op,
            before,
            donors,
            step: Step::Boundary,
        });
    }

    /// Start the next lookup of a running bridge; `false` without one.
    pub(in crate::replica_actor) fn schedule_bridge(&mut self) -> Result<bool, ActorError> {
        let Some((bridge, (log, op))) = self
            .lookup
            .bridge
            .and_then(|bridge| Some((bridge, bridge.wanted()?)))
        else {
            return Ok(false);
        };
        if log.accepted.op == op {
            // Its tail names the prefix; nothing needs reading.
            self.lookup.verified(log, log.accepted)?;
            self.more_work = true;
            return Ok(true);
        }
        let expected = (op == bridge.before.op).then_some(bridge.before);
        self.lookup_history(log, op, expected, HistoryReason::Lookup)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ozzy_proto::NodeId;
    use ozzy_replication::{Digest, HistoryEvidence, JournalGeneration};

    fn prefix(op: u64, byte: u8) -> Prefix {
        Prefix {
            op: OpNumber(op),
            digest: Digest::from_bytes([byte; 32]),
        }
    }

    /// A source that retired operation 10 and starts after 15, and two logs
    /// that reach past that.
    fn logs() -> (LogSource, [LogSource; 2]) {
        let log = |voter, op| LogSource {
            voter: NodeId::from_bytes([voter; 16]),
            generation: JournalGeneration(1),
            accepted: prefix(op, voter),
        };
        (log(1, 20), [log(2, 19), log(3, 22)])
    }

    const OLDER: OpNumber = OpNumber(10);

    fn lookup(source: LogSource, donors: &[LogSource]) -> Lookup {
        let mut slots = [None; 3];
        for (slot, donor) in slots.iter_mut().zip(donors) {
            *slot = Some(*donor);
        }
        Lookup {
            bridge: Some(Bridge {
                source,
                op: OLDER,
                before: prefix(15, 15),
                donors: slots,
                step: Step::Boundary,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn retired_prefix_needs_both_anchored_lineages_before_installation_reuses_local_bytes() {
        let (source, [donor, _]) = logs();
        let (older, boundary) = (prefix(10, 10), prefix(15, 15));
        let mut lookup = lookup(source, &[donor]);
        for step in [boundary, older] {
            lookup.verified(donor, step).unwrap();
            assert_eq!(lookup.get(source, OLDER), None);
            assert!(
                lookup
                    .compatible_local(source, Some(donor), older)
                    .is_none()
            );
        }
        lookup.verified(source, boundary).unwrap();
        assert_eq!(lookup.get(source, OLDER), Some(older.digest));
        // The donor's own tail, past the boundary, proves nothing.
        assert_eq!(
            lookup.compatible_local(source, Some(donor), older),
            Some((donor, boundary.op))
        );
        assert_eq!(lookup.compatible_local(source, Some(donor), boundary), None);
        let changed = LogSource {
            generation: JournalGeneration(2),
            ..donor
        };
        assert_eq!(lookup.compatible_local(source, Some(changed), older), None);
    }

    #[test]
    fn a_donor_that_diverged_before_the_boundary_makes_way_for_the_next() {
        let (source, [first, second]) = logs();
        let mut lookup = lookup(source, &[first, second]);
        lookup.verified(first, prefix(15, 99)).unwrap();
        assert!(!lookup.unavailable(source, OLDER));
        lookup.verified(second, prefix(15, 15)).unwrap();
        lookup.verified(second, prefix(10, 10)).unwrap();
        lookup.verified(source, prefix(15, 15)).unwrap();
        assert_eq!(lookup.get(source, OLDER), Some(prefix(10, 10).digest));
    }

    #[test]
    fn divergent_overlap_cannot_supply_ancestry_or_installation_bytes() {
        let (source, [donor, _]) = logs();
        let older = prefix(10, 10);
        let mut lookup = lookup(source, &[donor]);
        lookup.verified(donor, prefix(15, 99)).unwrap();
        assert!(lookup.bridge.is_none());
        assert_eq!(
            lookup.evidence(source, OLDER),
            Some(HistoryEvidence::Retired)
        );
        assert!(!lookup.contradicted(source));
        assert_eq!(lookup.compatible_local(source, Some(donor), older), None);
    }

    #[test]
    fn a_boundary_the_source_does_not_hold_proves_nothing() {
        let (source, donors) = logs();
        let mut lookup = lookup(source, &donors);
        lookup.verified(donors[0], prefix(15, 15)).unwrap();
        lookup.verified(donors[0], prefix(10, 10)).unwrap();
        lookup.verified(source, prefix(15, 99)).unwrap();
        assert!(lookup.bridge.is_none());
        // Not even that it retired the position.
        assert_eq!(lookup.evidence(source, OLDER), None);
        assert!(lookup.contradicted(source));
        assert!(!lookup.contradicted(donors[0]));
    }

    #[test]
    fn scope_change_discards_partial_proof_and_reuse_authority() {
        let (source, [donor, _]) = logs();
        let mut lookup = lookup(source, &[donor]);
        lookup.verified(donor, prefix(15, 15)).unwrap();
        lookup.reset_scope(ozzy_replication::Scope {
            group_id: ozzy_proto::GroupId::from_bytes([1; 16]),
            configuration_epoch: 1,
            configuration_digest: Digest::ZERO,
            view: 2,
        });
        assert!(lookup.bridge.is_none());
        assert!(lookup.compatible.is_none());
        assert_eq!(lookup.get(source, OLDER), None);
    }
}
