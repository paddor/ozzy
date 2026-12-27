//! History selection from a quorum of reports, verified against the chosen
//! source's pinned history.

use super::{LogSource, SelectedView, ViewChange, ViewChangeError};
use crate::{Digest, FrozenLog, OpNumber, Prefix, VoterSet};

/// What the pinned history of a log tells about one of its positions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryEvidence {
    /// The operation there has this digest.
    Digest(Digest),
    /// The voter retired the position, and no other reported log leads from
    /// there to what it kept.
    Retired,
}

impl ViewChange {
    /// Select the highest last-normal-view, then longest accepted lineage.
    ///
    /// `lookup` must be a nonblocking lookup into already verified, pinned
    /// canonical history anchored by the supplied source's exact tail digest.
    /// An isolated matching hash or a chunk from another generation is not such
    /// evidence. It returns the source's digest at the prefix's op; the prefix
    /// is the expected value, a fetch hint and never evidence. Missing bytes
    /// return `None`; fetch/verify them outside the core.
    /// At most six protected-prefix lookups are needed for three voters.
    ///
    /// The lookup confirms what the quorums already imply: the highest report
    /// holds every reported commit, and every accepted prefix of its own normal
    /// view. So a position that the source retired blocks nothing, if the
    /// source knows of a later commit. A prefix that contradicts the source
    /// still faults. Without proof, the primary knows nothing about its own log:
    /// staging chains from it, or never starts.
    ///
    /// Selection includes this primary's report and another distinct voter. It
    /// protects every reported commit and same-normal-view accepted prefix.
    /// Higher-normal-view histories may discard only older uncertain suffixes.
    pub fn select(
        &mut self,
        mut lookup: impl FnMut(LogSource, Prefix) -> Option<HistoryEvidence>,
    ) -> Result<SelectedView, ViewChangeError> {
        self.require_promised()?;
        self.require_primary()?;
        if let Some(selected) = self.selected {
            return Ok(selected);
        }
        let reports = self.reports;
        let Some(mut report) = reports[self.local] else {
            return Err(ViewChangeError::ReportQuorumMissing);
        };
        let local = report.log;
        let mut chosen = self.configuration.voter(self.local);
        let voters: VoterSet = reports
            .iter()
            .filter_map(|(voter, candidate)| candidate.map(|_| voter))
            .collect();
        if voters.len() < 2 {
            return Err(ViewChangeError::ReportQuorumMissing);
        }
        for (voter, candidate) in reports.iter() {
            let Some(candidate) = candidate else {
                continue;
            };
            let rank = (candidate.log.last_normal_view, candidate.log.accepted.op);
            let best = (report.log.last_normal_view, report.log.accepted.op);
            if rank == best && candidate.log.accepted != report.log.accepted {
                return Err(self.conflict());
            }
            if rank > best {
                report = *candidate;
                chosen = self.configuration.voter(voter);
            }
        }
        let source = LogSource {
            voter: chosen,
            generation: report.generation,
            accepted: report.log.accepted,
        };
        let mut committed = Prefix::GENESIS;
        for candidate in reports.values().flatten() {
            if candidate.log.committed.op > committed.op {
                committed = candidate.log.committed;
            }
            for prefix in protected(candidate.log, report.log) {
                self.verify_prefix(source, prefix, report.log.committed.op, &mut lookup)?;
            }
        }
        let selected = SelectedView {
            scope: self.scope(),
            source,
            committed,
            retained: retained(local, report.log, committed),
            voters,
        };
        self.selected = Some(selected);
        Ok(selected)
    }

    /// Check `prefix` against the log of `source`, which its voter knows as
    /// committed through `committed`.
    pub(crate) fn verify_prefix(
        &mut self,
        source: LogSource,
        prefix: Prefix,
        committed: OpNumber,
        lookup: &mut impl FnMut(LogSource, Prefix) -> Option<HistoryEvidence>,
    ) -> Result<(), ViewChangeError> {
        if prefix.op > source.accepted.op {
            return Err(self.conflict());
        }
        let digest = if prefix.op == OpNumber(0) {
            Digest::ZERO
        } else if prefix.op == source.accepted.op {
            source.accepted.digest
        } else {
            match lookup(source, prefix) {
                Some(HistoryEvidence::Digest(digest)) => digest,
                // A voter retires only what it knows as committed.
                Some(HistoryEvidence::Retired) if prefix.op < committed => return Ok(()),
                Some(HistoryEvidence::Retired) | None => {
                    return Err(ViewChangeError::HistoryMissing);
                }
            }
        };
        if digest != prefix.digest {
            return Err(self.conflict());
        }
        Ok(())
    }

    /// The checks of `prefix` against `source` that need no history. A
    /// staging stream through it checks the rest.
    pub(crate) fn require_streamed(
        &mut self,
        source: LogSource,
        prefix: Prefix,
    ) -> Result<(), ViewChangeError> {
        if prefix.op > source.accepted.op
            || (prefix.op == source.accepted.op && prefix != source.accepted)
            || (prefix.op == OpNumber(0) && prefix.digest != Digest::ZERO)
        {
            return Err(self.conflict());
        }
        Ok(())
    }
}

/// The prefixes of `log` that must lie in the `chosen` lineage: its commit,
/// and its accepted prefix when both share a normal view. The commit repeats
/// where only that one counts.
fn protected(log: FrozenLog, chosen: FrozenLog) -> [Prefix; 2] {
    let accepted = if log.last_normal_view == chosen.last_normal_view {
        log.accepted
    } else {
        log.committed
    };
    [log.committed, accepted]
}

/// This voter's longest prefix in the selected lineage, at most `committed`.
/// Selection checks its accepted prefix when it shares the `chosen` normal
/// view; otherwise only its commit.
fn retained(local: FrozenLog, chosen: FrozenLog, committed: Prefix) -> Prefix {
    let verified = if local.last_normal_view == chosen.last_normal_view {
        local.accepted
    } else {
        local.committed
    };
    if verified.op > committed.op {
        committed
    } else {
        verified
    }
}
