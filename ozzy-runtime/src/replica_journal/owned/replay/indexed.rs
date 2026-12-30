//! Replay located through the partition's selectors. A follower that missed
//! a few operations costs their extent, wherever they are: the newest
//! segments' selectors stay in memory, an older segment's load once through
//! the bounded cold cache. A captured history instead loads and checks the
//! whole segment first.

use super::{AppendBuffer, FetchedHistory, JournalError, PipelineLimits};
use crate::replica_journal::{history::Empty, owned::history::retained_predecessor};
use ozzy_journal::operation::CanonicalOperation;
use ozzy_journal_segment::{
    GroupJournal, HistoryError, JournalIndexError, JournalPartitionIndex, OperationRun,
    OperationRunLimits, WRITE_GROUP_ALIGNMENT,
};
use ozzy_replication::{LogSource, OpNumber, Prefix, wire::FetchOps};

/// The run after `predecessor` and the source it reads, or `None` when the
/// selectors cannot capture it, such as for a retired predecessor.
pub(super) fn capture(
    journal: &GroupJournal,
    reader: Option<&JournalPartitionIndex>,
    predecessor: Prefix,
    limits: PipelineLimits,
) -> Option<(OperationRun, LogSource)> {
    let written = journal.writer().written_position();
    let end = written_end(journal)?;
    let run = run(journal, reader, predecessor, end.op, limits)?;
    let source = LogSource {
        voter: journal.manifest().identity.replica_node_id,
        generation: written.generation(),
        accepted: end,
    };
    Some((run, source))
}

/// The last operation written to `journal`.
fn written_end(journal: &GroupJournal) -> Option<Prefix> {
    let next = journal.writer().written_position().next_chain();
    Some(Prefix {
        op: OpNumber(next.next_op_number().checked_sub(1)?),
        digest: next.previous_digest(),
    })
}

/// The run after `predecessor` up to `through`.
pub(in crate::replica_journal::owned) fn run(
    journal: &GroupJournal,
    reader: Option<&JournalPartitionIndex>,
    predecessor: Prefix,
    through: OpNumber,
    limits: PipelineLimits,
) -> Option<OperationRun> {
    reader?
        .prepare_operation_run(
            journal,
            OperationRunLimits {
                first: predecessor.op.0.checked_add(1)?,
                through: through.0,
                max_operations: limits.max_operations,
                // Each group is aligned for direct writes: an operation can
                // take up to its body plus a few blocks of framing and padding.
                max_bytes: limits
                    .max_operations
                    .saturating_mul(2 * WRITE_GROUP_ALIGNMENT)
                    .saturating_add(limits.max_body_bytes),
            },
        )
        .ok()?
}

/// Read `run` and answer `request` as a history fetch with backpressure
/// does: operations that continue its predecessor within its body budget,
/// or the size the first one needs.
pub(in crate::replica_journal::owned) async fn fetch(
    run: OperationRun,
    request: FetchOps,
    mut buffer: AppendBuffer,
) -> Result<FetchedHistory, JournalError> {
    let operations = run.read().await?;
    let first = operations.first().ok_or(HistoryError::Source)?;
    // The run continues its own chain; this ties it to the follower's.
    if first.previous_digest != request.predecessor.digest {
        return Err(HistoryError::Predecessor.into());
    }
    let budget = request.max_body_bytes as usize;
    let mut bytes = 0usize;
    let count = operations
        .iter()
        .take_while(|operation| {
            let fits = operation.body.len() <= budget - bytes;
            bytes += if fits { operation.body.len() } else { 0 };
            fits
        })
        .count();
    if count == 0 {
        let why = Empty::Budget(first.body.len());
        return Ok(FetchedHistory::empty(request, buffer, why));
    }
    if !buffer.reserve_incoming(bytes)? {
        return Ok(FetchedHistory::empty(request, buffer, Empty::Memory(bytes)));
    }
    let mut end = request.predecessor;
    for operation in &operations[..count] {
        buffer.push(CanonicalOperation {
            group_id: operation.group_id,
            configuration_epoch: operation.configuration_epoch,
            original_view: operation.original_view,
            op_number: operation.op_number,
            previous_digest: operation.previous_digest,
            kind: operation.kind,
            body: operation.body.as_ref(),
        })?;
        buffer.body_digests.push(operation.body_digest);
        end = Prefix {
            op: OpNumber(operation.op_number),
            digest: operation.digest,
        };
    }
    Ok(FetchedHistory {
        request,
        end,
        buffer,
        empty: None,
    })
}

/// The retained predecessor and the positions of `requested`. The writer knows
/// the last one. Any other is read and checked through its selector. `None`
/// when the selectors cannot serve, such as during a roll. A position outside
/// retained history is `None`.
pub(in crate::replica_journal::owned) async fn positions(
    journal: &GroupJournal,
    reader: Option<&mut JournalPartitionIndex>,
    requested: [OpNumber; 2],
) -> Option<Result<(Prefix, [Option<Prefix>; 2]), JournalError>> {
    let reader = reader?;
    let retained = retained_predecessor(journal);
    let end = written_end(journal)?;
    let mut positions = [None; 2];
    for (position, op) in positions.iter_mut().zip(requested) {
        if op == retained.op {
            *position = Some(retained);
            continue;
        }
        if op == end.op {
            *position = Some(end);
            continue;
        }
        if op < retained.op || op > end.op {
            continue;
        }
        *position = match reader.read_operation_number(journal, op.0).await {
            Ok(read) => read.map(|operation| Prefix {
                op,
                digest: operation.digest,
            }),
            Err(JournalIndexError::StaleCatalog) => return None,
            Err(error) => return Some(Err(error.into())),
        };
    }
    Some(Ok((retained, positions)))
}
