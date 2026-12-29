use super::*;
use crate::replica_actor::{ActorIds, RecoveryActor, RecoveryTiming};
use crate::replica_journal::{
    OwnedRecoveringJournal, OwnedRecoveryGenerations, OwnedRecoveryOpen, ShardRecoveringJournal,
};

use ozzy_replication::{
    Scope, StartViewChange,
    wire::{Control, encode_control},
};

mod busy;
mod scheduled;

/// The new store of the copy that recovers.
fn replacement_config() -> OwnedConfig {
    let mut config = config("/replacement", 4);
    config.identity.replica_node_id = NodeId::from_bytes([3; 16]);
    config.append_buffers = 12;
    config
}

pub(super) fn recovery_actor(
    controller: &mut Controller,
    io: Local,
    sessions: [LinkSessionId; 3],
) -> (RecoveryActor, crate::memory::Owner) {
    let memory = payload_owner(1024 * 1024);
    let mode = OwnedRecoveryOpen::FormatNew {
        segment_capacity: 32768,
    };
    let store = (replacement_config(), mode);
    let actor = recovery_of(controller, io, store, sessions, Some(&memory));
    (actor, memory)
}

/// The copy that `config` describes, opened for a recovery as `mode` says.
pub(super) fn recovery_of(
    controller: &mut Controller,
    io: Local,
    (config, mode): (OwnedConfig, OwnedRecoveryOpen),
    sessions: [LinkSessionId; 3],
    memory: Option<&crate::memory::Owner>,
) -> RecoveryActor {
    let generations = OwnedRecoveryGenerations {
        attempt: JournalGeneration(900),
        temporary: JournalGeneration(901),
    };
    let (mut owner, startup) = drive(
        controller,
        OwnedRecoveringJournal::start(config, io, generations, mode),
    )
    .unwrap();
    if let Some(memory) = memory {
        owner.bind_append_memory(memory).unwrap();
    }
    let journal =
        ShardRecoveringJournal::from_owned(owner, ShardJournalConfig::default(), || 123).unwrap();
    let ids = ActorIds::deterministic(
        std::num::NonZeroU64::new(9).unwrap(),
        crate::replica_actor::ReceiptHandles::default(),
    );
    let config = ActorConfig {
        sessions,
        ..actor_config()
    };
    RecoveryActor::new_with_ids(journal, startup, config, RecoveryTiming::default(), ids).unwrap()
}

/// The word of `broker` that it leaves for the view in `scope`.
pub(super) fn leaves_for(broker: u8, scope: Scope) -> Message {
    let mut metadata = [0; 256];
    let control = Control::StartViewChange(StartViewChange { scope });
    let from = NodeId::from_bytes([broker + 1; 16]);
    let session = actor_config().sessions[usize::from(broker)];
    let encoded = encode_control(from, session, control, &mut metadata).unwrap();
    Message::multipart([
        bytes::Bytes::copy_from_slice(from.as_bytes()),
        bytes::Bytes::copy_from_slice(&encoded.header),
        bytes::Bytes::copy_from_slice(&metadata[..encoded.metadata_bytes]),
        bytes::Bytes::new(),
    ])
}
