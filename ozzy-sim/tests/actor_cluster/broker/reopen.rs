//! How a broker stops in order, and how a start opens its stores: as they
//! are, or as copies that take their history from the other brokers.

use super::{GROUPS, Shape, generation, journal_config};
use crate::disk::Disk;
use ozzy_io::Local;
use ozzy_journal_segment::DirectoryError;
use ozzy_proto::GroupId;
use ozzy_replication::{JournalGeneration, driver::CleanStop};
use ozzy_runtime::{
    replica_actor::{
        ActorConfig, ActorIds, PartitionActor, PartitionActors, RecoveryActor, RecoveryTiming,
        ScheduledRecovery,
    },
    replica_journal::{
        ClockReading, JournalError, JournalStartup, OwnedJournal, OwnedRecoveringJournal,
        OwnedRecoveryGenerations, OwnedRecoveryOpen, RecoveryStartup, ShardJournalConfig,
        ShardRecoveringJournal,
    },
};
use std::{
    pin::pin,
    task::{Context, Poll, Waker},
};

/// What a start finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    /// The stores as the dead process left them.
    Open,
    /// The stores after an orderly stop. Its evidence lets a leader resume
    /// its view.
    Clean,
    /// No stores: the copies recover, as after `ozzy replace`.
    Replace,
    /// Stores the operator does not trust: the copies recover, as after
    /// `ozzy recover --quarantine`.
    Quarantine,
}

/// A partition's opened store.
pub(super) enum Opened {
    Normal(Box<(OwnedJournal, JournalStartup)>),
    Recovering(Box<(OwnedRecoveringJournal, RecoveryStartup)>),
}

/// Stop the shard in order. Returns the evidence of each leader.
pub(super) fn stop(
    index: usize,
    shard: PartitionActors,
    disk: &mut Disk,
) -> Result<Vec<(GroupId, CleanStop)>, String> {
    let mut closing = pin!(shard.stop());
    for _ in 0..10_000 {
        if let Poll::Ready(result) = closing
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return result.map_err(|error| format!("broker {index}: shutdown: {error}"));
        }
        disk.settle();
    }
    Err(format!("broker {index}: shutdown did not drain"))
}

/// Open the store of `group` as `start` finds it. A recovery that the stop
/// interrupted goes on, as every broker start has it.
pub(super) fn open(
    (index, incarnation, group): (usize, u64, usize),
    shape: Shape,
    start: Start,
    evidence: &[(GroupId, CleanStop)],
    (disk, io): (&mut Disk, &Local),
) -> Result<Opened, String> {
    let config = journal_config(index, shape, group);
    let base = generation(index, incarnation, group);
    let mode = match start {
        Start::Open | Start::Clean => {
            match disk.drive(OwnedJournal::open(config.clone(), io.clone(), base)) {
                Ok((owner, mut startup)) => {
                    if let Some((_, stop)) = evidence.iter().find(|(id, _)| *id == GROUPS[group]) {
                        startup.clean_stop(*stop);
                    }
                    return Ok(Opened::Normal(Box::new((owner, startup))));
                }
                Err(JournalError::Directory(DirectoryError::ConfigurationMismatch)) => {
                    OwnedRecoveryOpen::Resume
                }
                Err(error) => {
                    return Err(format!("broker {index}: reopen group {group}: {error}"));
                }
            }
        }
        Start::Replace => OwnedRecoveryOpen::FormatNew {
            segment_capacity: shape.segment_bytes,
        },
        Start::Quarantine => OwnedRecoveryOpen::Quarantine,
    };
    // Apart from every generation `generation` gives an ordinary start.
    let generations = OwnedRecoveryGenerations {
        attempt: JournalGeneration(base.0 + (1 << 64)),
        temporary: JournalGeneration(base.0 + (2 << 64)),
    };
    disk.drive(OwnedRecoveringJournal::start(
        config,
        io.clone(),
        generations,
        mode,
    ))
    .map(|opened| Opened::Recovering(Box::new(opened)))
    .map_err(|error| format!("broker {index}: recover group {group} {mode:?}: {error}"))
}

/// The actor of a copy that recovers.
pub(super) fn recovering(
    (owner, startup): (OwnedRecoveringJournal, RecoveryStartup),
    clock: impl Fn() -> ClockReading + 'static,
    config: &ActorConfig,
    ids: ActorIds,
) -> Result<PartitionActor, String> {
    let journal = ShardRecoveringJournal::from_owned(owner, ShardJournalConfig::default(), clock)
        .map_err(|error| format!("recovering journal: {error}"))?;
    RecoveryActor::new_with_ids(journal, startup, *config, RecoveryTiming::default(), ids)
        .map(|actor| PartitionActor::Recovering(Box::new(ScheduledRecovery::new(actor))))
        .map_err(|error| format!("recovery actor: {error}"))
}
