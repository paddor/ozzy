//! Owner work shared by journal commands: replies that decide whether the
//! owner fences, and file work that continues as a detached job.

use super::{Job, State};
use crate::replica_journal::commands::{Done, fault_log, read_fault};
use crate::replica_journal::{
    ClockReading, JournalError, ProposalValidation, ReleaseTurn, Turn, TurnResult,
    owned::release::ReleaseStep,
};

/// Detached file work a command left behind, and whether it fenced the owner.
pub(in crate::replica_journal) struct Outcome {
    pub(super) job: Option<Job>,
    pub(super) failed: bool,
}

impl Outcome {
    pub(in crate::replica_journal) fn done(failed: bool) -> Self {
        Self { job: None, failed }
    }

    pub(in crate::replica_journal) fn job(job: Job) -> Self {
        Self {
            job: Some(job),
            failed: false,
        }
    }
}

/// A command that replied in place. `true` fenced the owner.
impl From<bool> for Outcome {
    fn from(failed: bool) -> Self {
        Self::done(failed)
    }
}

/// Detach prepared file work, or fail the command with its preparation error.
pub(in crate::replica_journal) fn detach<W, T>(
    prepared: Result<W, JournalError>,
    done: Done<T>,
    start: impl FnOnce(W, Done<T>) -> Job,
) -> Outcome {
    match prepared {
        Ok(work) => Outcome::job(start(work, done)),
        Err(error) => Outcome::done(done.finish_read(Err(error))),
    }
}

/// Continue a prepared delay step or held-row load as a detached job.
pub(in crate::replica_journal) fn detach_step(
    step: Result<ReleaseStep, JournalError>,
    done: Done<ReleaseTurn>,
) -> Outcome {
    let turn = match step {
        Ok(ReleaseStep::Read(read)) => {
            return Outcome::job(super::jobs::release(read, done));
        }
        Ok(ReleaseStep::Idle) => Ok(ReleaseTurn::default()),
        Err(error) => Err(error),
    };
    Outcome::done(done.finish_read(turn))
}

/// Reply to a proposal. Only a storage fault among its rejections fences the owner.
pub(in crate::replica_journal) fn reply_proposal(
    result: ProposalValidation,
    done: Done<ProposalValidation>,
) -> bool {
    let failed =
        matches!(&result, ProposalValidation::Rejected { reason, .. } if read_fault(reason));
    if failed && let ProposalValidation::Rejected { reason, .. } = &result {
        fault_log(reason);
    }
    done.send(Ok(result));
    failed
}

pub(in crate::replica_journal) fn reply_turn(
    result: Result<Box<TurnResult>, JournalError>,
    done: Done<Box<TurnResult>>,
) -> bool {
    let fault = crate::replica_journal::turn::fault(&result);
    if let Some(error) = fault {
        fault_log(error);
    }
    let failed = fault.is_some();
    done.send(result);
    failed
}

/// Admit, validate and apply one actor turn, in that order.
pub(in crate::replica_journal) async fn turn(
    state: &mut State,
    turn: Turn,
    time: ClockReading,
) -> Result<TurnResult, JournalError> {
    let admitted = turn
        .admit
        .map(|(ticket, validated)| state.owner.admit_append(ticket, validated))
        .transpose()?;
    if admitted.is_some()
        && (turn
            .propose
            .as_ref()
            .is_some_and(|(_, buffer)| state.owner.validation_may_read(&buffer.0))
            || turn
                .validate
                .as_ref()
                .is_some_and(|(_, buffer)| state.owner.validation_may_read(buffer)))
    {
        return Ok(TurnResult {
            admitted,
            proposal: None,
            validated: None,
            applied: None,
            deferred: Some(Box::new(Turn {
                propose: turn.propose,
                validate: turn.validate,
                apply: turn.apply,
                ..Default::default()
            })),
        });
    }
    let proposal = match turn.propose {
        Some((ticket, buffer)) => Some(state.owner.propose_append(ticket, buffer, time).await),
        None => None,
    };
    let validated = match turn.validate {
        Some((ticket, buffer)) => Some(state.owner.validate_received(ticket, buffer).await),
        None => None,
    };
    let applied = turn
        .apply
        .map(|ticket| state.owner.apply(ticket))
        .transpose()?;
    Ok(TurnResult {
        admitted,
        proposal,
        validated,
        applied,
        deferred: None,
    })
}
