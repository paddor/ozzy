//! Summaries of sealed segments that no proof covers: those from before this
//! owner opened, and those of a delayed partition that stored no record. A job
//! reads the segment beside later writes, and the turn after it plans.

use super::super::JournalError;
use super::{Retention, job::Job};
use ozzy_core::retention::Segment;
use ozzy_journal_segment::{GroupJournal, SegmentSummaryScan};
use ozzy_proto::PartitionIncarnation;

/// One captured read of a sealed segment and the memory it holds.
#[derive(Debug)]
pub(in crate::replica_journal) struct SummaryWork {
    attempt: u64,
    scan: SegmentSummaryScan,
    _scratch: Option<crate::memory::Charge>,
}

/// The outcome of a `SummaryWork`.
#[derive(Debug)]
pub(in crate::replica_journal) struct SummaryDone {
    attempt: u64,
    result: Result<Segment, JournalError>,
}

impl SummaryWork {
    pub(in crate::replica_journal) async fn run(self) -> SummaryDone {
        SummaryDone {
            attempt: self.attempt,
            result: self.scan.run().await.map_err(Into::into),
        }
    }
}

impl Retention {
    /// The first of the `maximum` oldest segments that is sealed and has no
    /// summary yet.
    pub(super) fn unsummarized(&self, journal: &GroupJournal, maximum: usize) -> Option<u64> {
        let mut oldest = journal.manifest().segments.iter().take(maximum);
        oldest
            .find(|it| it.sealed.is_some() && !self.sealed.contains_key(&it.segment_id))
            .map(|it| it.segment_id)
    }

    /// Capture `segment` for a job that summarizes what it holds of
    /// `partition`. An earlier job's failure fails the turn instead.
    pub(super) fn summarize(
        &mut self,
        journal: &GroupJournal,
        segment: u64,
        partition: PartitionIncarnation,
        scratch: Option<crate::memory::Charge>,
    ) -> Result<(), JournalError> {
        if let Some(error) = self.summarizing.take_done() {
            return Err(*error);
        }
        let scan = journal.prepare_segment_summary(segment, partition)?;
        let attempt = self.next_attempt();
        self.summarizing = Job::Captured(Box::new(SummaryWork {
            attempt,
            scan,
            _scratch: scratch,
        }));
        Ok(())
    }

    /// Captured segment read for the shard to run as a job.
    pub(in crate::replica_journal) fn take_summary_work(&mut self) -> Option<SummaryWork> {
        self.summarizing.start(|work| work.attempt)
    }

    /// Keep a summary only for the attempt still running: the history an
    /// abandoned one read may be replaced. A failure waits for the next turn.
    pub(in crate::replica_journal) fn complete_summary(&mut self, done: SummaryDone) {
        if !self.summarizing.running(done.attempt) {
            return;
        }
        self.summarizing = match done.result {
            Ok(summary) => {
                self.sealed.insert(summary.id, summary);
                Job::Idle
            }
            Err(error) => Job::Done(Box::new(error)),
        };
    }
}
