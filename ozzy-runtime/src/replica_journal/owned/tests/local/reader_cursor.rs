//! A cursor over a journal whose command slots are all taken.

use super::*;
use crate::replica_actor::ReaderCursor;
use crate::replica_journal::{PartitionReadBuffer, ShardJournalConfig, SubmitError};
use ozzy_proto::reader::{RecordHeader, RecordsEncoder, Source, Start, Subscription};
use ozzy_proto::{LinkSessionId, SubscriptionId, data};

const READ: PartitionReadLimits = PartitionReadLimits {
    max_records: 8,
    max_parts: 16,
    max_payload_bytes: 4096,
};

const SENT: data::DataLimits = data::DataLimits {
    envelope: ozzy_proto::EnvelopeLimits {
        max_metadata_bytes: 4096,
        max_payload_bytes: 4096,
    },
    max_records: 8,
    max_parts: 16,
    max_record_bytes: 4096,
};

/// All readers of a partition share one arena. This cursor may find next that
/// it is at the end, and then waits for a record, however long that takes.
#[test]
fn a_read_that_the_journal_refuses_gives_its_arena_back() {
    let (mut controller, io) = setup();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(local_config(), io, JournalGeneration(1), 32768),
    )
    .unwrap();
    journal
        .bind_append_memory(&payload_owner(1024 * 1024))
        .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    let first = append(&journal, 12, 0);
    commit(&mut controller, &mut journal, &mut driver, first);
    let mut journal = journal
        .into_shard_journal(ShardJournalConfig::default(), || 123)
        .unwrap();
    let arena = journal.lease_append_buffer().unwrap();
    let pool = PartitionReadBuffer::new(arena, READ, std::sync::Arc::default());
    let ticket = driver.begin_validation().unwrap();
    let scope = ticket.scope();
    let source = Source {
        authority: data::Authority {
            group_id: scope.group_id,
            config_epoch: scope.configuration_epoch,
            view: scope.view,
        },
        partition: partition(),
        owner_epoch: OwnerEpoch::INITIAL.get(),
    };
    let header = RecordHeader {
        subscription: Subscription {
            id: SubscriptionId::from_bytes([4; 16]),
            generation: 1,
        },
        source,
        first_offset: 0,
    };
    let envelope = ozzy_proto::Envelope {
        opcode: ozzy_proto::Opcode::Records,
        response: false,
        request_id: None,
        sender: NodeId::from_bytes([1; 16]),
        session: Some(LinkSessionId::from_bytes([3; 16])),
    };
    let (mut metadata, mut payload) = (Vec::with_capacity(4096), Vec::with_capacity(4096));
    let mut output =
        RecordsEncoder::new(envelope, header, &mut metadata, &mut payload, SENT).unwrap();

    let mut cursor = ReaderCursor::new(pool.clone(), Some(Offset::ZERO));
    let mut cx = Context::from_waker(std::task::Waker::noop());
    // The cursor opens, and then waits for the arena that another one has.
    let other = pool.try_lease();
    assert!(other.is_some());
    let read = cursor.poll(ticket, &mut journal, &mut output, &mut cx);
    assert!(read.is_pending(), "read without an arena: {read:?}");
    drop(other);
    let mut taken = Vec::new();
    let refused = loop {
        match journal.seek_reader(ticket, partition(), Start::Offset(0)) {
            Ok(completion) => taken.push(completion),
            Err(refused) => break refused,
        }
    };
    assert_eq!(refused, SubmitError::Full);
    for _ in 0..3 {
        let read = cursor.poll(ticket, &mut journal, &mut output, &mut cx);
        assert!(read.is_pending(), "read without a command slot: {read:?}");
        assert!(pool.try_lease().is_some(), "the refused cursor kept it");
    }
}
