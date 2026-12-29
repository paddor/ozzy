//! Producer batches as tests write them. They reach a proposal the way a
//! broker takes them: as a wire APPEND, encoded and validated.

use super::*;
use ozzy_proto::append::{
    Append, AppendKey, Authority, DataLimits, PayloadEncoding, Policy, PreparedPayload, Record,
    encode_append, validate_append,
};

/// One producer sequence range, without offsets or timestamps.
#[derive(Debug)]
pub(in crate::replica_journal::owned::tests) struct ProducerAppend<'a> {
    pub(in crate::replica_journal::owned::tests) partition: PartitionIncarnation,
    pub(in crate::replica_journal::owned::tests) owner_epoch: OwnerEpoch,
    pub(in crate::replica_journal::owned::tests) producer_id: ProducerId,
    pub(in crate::replica_journal::owned::tests) producer_epoch: ProducerEpoch,
    pub(in crate::replica_journal::owned::tests) first_sequence: ProducerSequence,
    pub(in crate::replica_journal::owned::tests) records: Vec<AppendRecord<'a>>,
}

pub(in crate::replica_journal::owned::tests) trait PrepareAppend {
    /// Prepare a batch that every group and view admits.
    fn prepare_append(&mut self, request: ProducerAppend<'_>) -> Result<(), JournalError>;

    /// Prepare a batch for the leader `authority` names.
    fn prepare_authorized(
        &mut self,
        authority: Authority,
        request: ProducerAppend<'_>,
    ) -> Result<(), JournalError>;

    /// Hold the prepared batch until its records' due times.
    fn schedule(&mut self, due_millis: &[u64]) -> Result<(), JournalError>;
}

impl PrepareAppend for ProposalBuffer {
    fn prepare_append(&mut self, request: ProducerAppend<'_>) -> Result<(), JournalError> {
        let anyone = Authority {
            group_id: GroupId::from_bytes([1; 16]),
            config_epoch: 1,
            view: 0,
        };
        if self.0.is_producer() {
            self.0.proposal_authority = Some(anyone);
        }
        let prepared = self.prepare_authorized(anyone, request);
        self.0.proposal_authority = None;
        prepared
    }

    fn prepare_authorized(
        &mut self,
        authority: Authority,
        request: ProducerAppend<'_>,
    ) -> Result<(), JournalError> {
        prepare_wire(self, authority, &request, PayloadEncoding::Raw).map(drop)
    }

    fn schedule(&mut self, due_millis: &[u64]) -> Result<(), JournalError> {
        self.0.schedule(due_millis.iter().copied())
    }
}

/// Send `request` over the wire into `buffer`, for any append policy. Returns
/// the encoded payload.
pub(in crate::replica_journal::owned::tests) fn prepare_wire(
    buffer: &mut ProposalBuffer,
    authority: Authority,
    request: &ProducerAppend<'_>,
    encoding: PayloadEncoding,
) -> Result<Vec<u8>, JournalError> {
    let records: Vec<_> = request
        .records
        .iter()
        .map(|record| Record {
            encoding: record.encoding,
            message_id: record.message_id,
            parts: &record.parts,
        })
        .collect();
    let mut payload: Vec<u8> = records
        .iter()
        .flat_map(|record| record.parts.concat())
        .collect();
    if encoding == PayloadEncoding::Lz4 {
        payload = lz4rip::block::compress(&payload);
    }
    let limits = DataLimits::default();
    let mut metadata = Vec::with_capacity(limits.envelope.max_metadata_bytes);
    let header = encode_append(
        ozzy_proto::Envelope {
            opcode: ozzy_proto::Opcode::Append,
            response: false,
            request_id: Some(ozzy_proto::RequestId::from_bytes([1; 16])),
            sender: NodeId::from_bytes([2; 16]),
            session: Some(ozzy_proto::LinkSessionId::from_bytes([3; 16])),
        },
        Append {
            authority,
            partition: request.partition,
            owner_epoch: request.owner_epoch.get(),
            key: AppendKey {
                producer_id: request.producer_id,
                producer_epoch: request.producer_epoch.get(),
                first_sequence: request.first_sequence.get(),
            },
            policy: Policy::LocalDurable,
            due_millis: None,
            records: &records,
        },
        &mut metadata,
        PreparedPayload {
            encoding,
            encoded_bytes: payload.len(),
        },
        limits,
    )
    .unwrap();
    let packet =
        ozzy_proto::decode_packet(&[&header, &metadata, &payload], limits.envelope).unwrap();
    let prepared = buffer.prepare_wire_append(validate_append(packet, limits).unwrap());
    buffer.0.proposal_policy = None;
    prepared.map(|()| payload)
}
