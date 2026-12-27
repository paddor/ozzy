//! A delay step's wait for memory of its shard.

use super::{ReleaseRead, ReleaseStep, Work};
use crate::replica_journal::{JournalError, ProposalBuffer};
use crate::signal::CloseSignal;
use ozzy_journal::operation::OperationKind;
use std::cell::Cell;
use std::rc::Rc;

/// What an actor and its delay step know of each other while the step waits
/// for memory of its shard.
#[derive(Debug, Clone, Default)]
pub struct MemoryWait(Rc<Waiting>);

#[derive(Debug, Default)]
struct Waiting {
    /// The step has nothing else to do.
    waits: Cell<bool>,
    given_up: CloseSignal,
}

impl MemoryWait {
    /// Whether the step only waits for memory.
    pub(crate) fn waits(&self) -> bool {
        self.0.waits.get()
    }

    /// End the step without a proposal if it has to wait, now or later.
    pub(crate) fn give_up(&self) {
        self.0.given_up.close();
    }

    /// Copy the encoded `body` of a step into `buffer` once there is memory.
    /// `false` when the actor gave up before.
    pub(super) async fn push(
        &self,
        buffer: &mut ProposalBuffer,
        (kind, body): (OperationKind, &[u8]),
    ) -> Result<bool, JournalError> {
        self.0.waits.set(true);
        let reserved = tokio::select! {
            biased;
            reserved = buffer.reserve_payload(body.len()) => Some(reserved),
            () = self.0.given_up.closed() => None,
        };
        self.0.waits.set(false);
        let Some(reserved) = reserved else {
            return Ok(false);
        };
        reserved?;
        buffer.push(kind, body)?;
        Ok(true)
    }
}

impl ReleaseStep {
    /// The step that does `work` beside writes for the owner of `key`.
    pub(super) fn detached(key: &Rc<()>, work: Work) -> Self {
        Self::Read(ReleaseRead {
            key: key.clone(),
            memory: MemoryWait::default(),
            work,
        })
    }

    /// Have the step tell `memory` when that is all it waits for.
    pub(in crate::replica_journal) fn telling(mut self, memory: MemoryWait) -> Self {
        if let Self::Read(read) = &mut self {
            read.memory = memory;
        }
        self
    }
}
