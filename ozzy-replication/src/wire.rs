//! Bounded native replica messages. No I/O or implicit consensus authority.
//!
//! The transport supplies an independently authenticated voter/session binding.
//! Scope decoding checks the immutable configuration; the production cores still
//! decide whether the message's view, history, role, and evidence are admissible.

#![cfg_attr(not(test), warn(clippy::arithmetic_side_effects))]

mod election;
mod flow;
mod prepare;
mod publication;
pub use publication::{
    PUBLICATION_BYTES, PUBLICATION_TOPIC_BYTES, decode_publication, encode_publication,
    publication_topic,
};
mod checkpoint;
mod error;
mod recovery;
pub use checkpoint::{
    CheckpointMessage, CheckpointRequest, HistoryFence, HistoryPending, HistoryRetired,
    encode_checkpoint, encode_history_pending, encode_history_retired,
};
mod fields;
mod transfer;

pub use error::WireError;
pub use flow::{FlowMessage, FlowProbe, FlowState, encode_flow_probe, encode_flow_state};
pub use prepare::{
    Operation, Operations, Prepare, PrepareBatch, PrepareBinding, VerifiedOperation, bind_prepare,
    encode_flow_prepare, encode_prepare_template,
};
pub use recovery::{
    RecoveryMessage, RecoveryRequest, RecoveryState, encode_recovery, encode_recovery_state,
};
pub use transfer::{FetchOps, OpsBatch, encode_fetch, encode_ops};

use fields::{ReadFields, WriteFields, validate_election_view, validate_prefix, validate_scope};
use ozzy_proto::beat::SHARD_BYTES;
use ozzy_proto::layout::{Reader, Writer};
use ozzy_proto::{Envelope, EnvelopeLimits, Opcode};
use ozzy_proto::{LinkSessionId, NodeId};

use crate::flow::{FlowError, ReceiveEpoch};
use crate::{
    BeatSource, Commit, Configuration, DoViewChange, Prefix, PrepareOk, Scope, StartView,
    StartViewChange,
};

const COMMON_BYTES: usize = 80;

/// The header of an encoded packet with a payload, and how much of the caller's
/// metadata and payload buffers it uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Encoded {
    /// First Ozzy frame.
    pub header: [u8; ozzy_proto::ENVELOPE_BYTES],
    /// Valid second-frame bytes.
    pub metadata_bytes: usize,
    /// Valid third-frame bytes.
    pub payload_bytes: usize,
}

/// Authenticated peer and established session supplied by the transport adapter.
///
/// Construction checks membership and nonzero IDs, not cryptographic identity.
/// Never construct this binding from untrusted packet fields or routing IDs alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerBinding {
    configuration: Configuration,
    peer: NodeId,
    session: LinkSessionId,
    receive_epoch: Option<ReceiveEpoch>,
}

impl PeerBinding {
    /// Bind one independently authenticated configured voter to its live session.
    pub fn new(
        configuration: Configuration,
        peer: NodeId,
        session: LinkSessionId,
    ) -> Result<Self, WireError> {
        configuration.voter_index(peer)?;
        if session.as_bytes() == &[0; 16] {
            return Err(WireError::Peer);
        }
        Ok(Self {
            configuration,
            peer,
            session,
            receive_epoch: None,
        })
    }

    /// Require epoch-bound normal payloads bound to this locally issued receive epoch.
    ///
    /// Set only from the receiver's own current flow state, never incoming fields.
    /// A `PREPARE_FLOW` of another epoch is then rejected before its bodies are
    /// decoded and hashed. Control and installation-history messages retain
    /// their independent rules.
    #[must_use]
    pub const fn with_receive_epoch(mut self, epoch: ReceiveEpoch) -> Self {
        self.receive_epoch = Some(epoch);
        self
    }
}

/// Local sender, established link session, and bounds of one encoded packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodeContext {
    /// Configured local voter, written as envelope sender and embedded voter.
    pub sender: NodeId,
    /// Established session of the destination link.
    pub session: LinkSessionId,
    /// Frame and operation bounds of the encoded packet.
    pub limits: WireLimits,
}

/// Directional receive and command work bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireLimits {
    /// Maximum actual metadata and payload frame sizes.
    pub envelope: EnvelopeLimits,
    /// Maximum canonical operations in a prepare/history response, independent of records.
    pub max_operations: usize,
}

impl WireLimits {
    /// Conservative shared prepare/history profile. Round the largest fixed
    /// metadata span up to 16 bytes, preserving room for control exchanges.
    pub fn for_transfer(max_operations: usize, max_body_bytes: usize) -> Option<Self> {
        let fixed = transfer::FETCH_BYTES
            .max(transfer::OPS_FIXED_BYTES)
            .max(prepare::BATCH_BYTES)
            .next_multiple_of(16);
        Some(Self {
            envelope: EnvelopeLimits {
                max_metadata_bytes: max_operations
                    .checked_mul(prepare::DESCRIPTOR_BYTES)?
                    .checked_add(fixed)?,
                max_payload_bytes: max_body_bytes,
            },
            max_operations,
        })
    }

    /// Bound a routed native message, including its 16-byte destination identity.
    pub fn message_bytes(self) -> Option<usize> {
        self.envelope
            .max_metadata_bytes
            .checked_add(self.envelope.max_payload_bytes)?
            .checked_add(ozzy_proto::ENVELOPE_BYTES + 16)
    }
}

impl Default for WireLimits {
    fn default() -> Self {
        Self {
            envelope: EnvelopeLimits::default(),
            max_operations: 64,
        }
    }
}

/// Fixed-size replica control metadata. Receipt alone has no authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Control {
    /// Cumulative durable backup evidence plus its current session fence.
    PrepareOk {
        /// Matching contiguous prefix after successful disk synchronization.
        ack: PrepareOk,
    },
    /// Primary's cumulative commit announcement or idle heartbeat.
    Commit(Commit),
    /// A settled primary's heartbeat that also offers to rest: broker beats
    /// naming `source` then stand in for this group's heartbeats.
    Rest {
        /// The commit this heartbeat announces.
        commit: Commit,
        /// The primary's shard and its epoch.
        source: BeatSource,
    },
    /// A settled backup's durable vote that also accepts the offer.
    RestOk {
        /// The backup's cumulative durable evidence.
        ack: PrepareOk,
        /// The backup's shard and its epoch.
        source: BeatSource,
    },
    /// Volatile suspicion about this current view, not a durable promise or vote.
    ExitView(Scope),
    /// First election phase, emitted after the sender's durable view promise.
    StartViewChange(StartViewChange),
    /// Frozen full-WAL descriptor for the candidate's second-phase quorum.
    DoViewChange(DoViewChange),
    /// Primary's durably installed selected lineage, not a backup installation.
    StartView(StartView),
}

impl Control {
    /// Claimed prefix for routing/replay hints. This does not validate its evidence.
    pub const fn acknowledged(self) -> Option<Prefix> {
        match self.ack() {
            Some(ack) => Some(ack.durable),
            None => None,
        }
    }

    /// The acknowledgment of a backup, resting or not.
    pub(crate) const fn ack(self) -> Option<PrepareOk> {
        match self {
            Self::PrepareOk { ack } | Self::RestOk { ack, .. } => Some(ack),
            _ => None,
        }
    }

    /// The commit announcement of a primary, resting or not.
    pub(crate) const fn commit(self) -> Option<Commit> {
        match self {
            Self::Commit(commit) | Self::Rest { commit, .. } => Some(commit),
            _ => None,
        }
    }

    /// Whether only the primary of the named view says this.
    pub(crate) const fn announces(self) -> bool {
        self.commit().is_some() || matches!(self, Self::StartView(_))
    }

    /// The beat source a rest offer or its acceptance names.
    const fn source(self) -> Option<BeatSource> {
        match self {
            Self::Rest { source, .. } | Self::RestOk { source, .. } => Some(source),
            _ => None,
        }
    }

    /// Exact group, immutable configuration digest, and active/proposed view.
    pub const fn scope(self) -> Scope {
        match self {
            Self::PrepareOk { ack } | Self::RestOk { ack, .. } => ack.scope,
            Self::Commit(commit) | Self::Rest { commit, .. } => commit.scope,
            Self::ExitView(scope) => scope,
            Self::StartViewChange(message) => message.scope,
            Self::DoViewChange(message) => message.scope,
            Self::StartView(message) => message.scope,
        }
    }

    fn opcode(self) -> Opcode {
        match self {
            Self::PrepareOk { .. } => Opcode::PrepareOk,
            Self::Commit(_) => Opcode::Commit,
            Self::Rest { .. } => Opcode::Rest,
            Self::RestOk { .. } => Opcode::RestOk,
            Self::ExitView(_) => Opcode::ExitView,
            Self::StartViewChange(_) => Opcode::StartViewChange,
            Self::DoViewChange(_) => Opcode::DoViewChange,
            Self::StartView(_) => Opcode::StartView,
        }
    }
}

/// Decoded replica command, still subject to role/history checks in the core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaMessage<'a> {
    /// The sender retired what this receiver needs, see [`HistoryRetired`].
    /// Never new authority.
    HistoryRetired(HistoryRetired),
    /// The sender's journal works on a request for its checkpoint or log.
    HistoryPending(HistoryPending),
    /// Request for a range of checkpoint state, or its bytes, for a copy that
    /// recovers or a voter that fell behind.
    Checkpoint(CheckpointMessage<'a>),
    /// Fresh lost-state evidence, neither receipt credit nor a normal/election vote.
    Recovery(RecoveryMessage),
    /// Receipt/credit exchange or epoch-bound data; never durable quorum evidence.
    Flow(FlowMessage<'a>),
    /// Fixed-size quorum/control evidence from the bound sender.
    Control(Control),
    /// Correlated bounded request for an independently pinned source lineage.
    FetchOps(FetchOps),
    /// Hash-validated response bytes, not a normal prepare or commit announcement.
    Ops(OpsBatch<'a>),
}

/// Envelope and valid prefix length in the caller's reusable metadata buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlEncoding {
    /// First Ozzy frame, with exact lengths for this encoding.
    pub header: [u8; 64],
    /// Second frame length; the third frame must be present and empty.
    pub metadata_bytes: usize,
}

/// Seal the envelope of a message with frames of `metadata_bytes` and
/// `payload_bytes`, and write the scope its metadata starts with. A message
/// that does not fit leaves `output` unchanged.
fn open(
    envelope: Envelope,
    (metadata_bytes, payload_bytes): (usize, usize),
    scope: Scope,
    output: &mut [u8],
    limits: EnvelopeLimits,
) -> Result<([u8; ozzy_proto::ENVELOPE_BYTES], Writer<'_>), WireError> {
    let header = envelope.encode_header(metadata_bytes, payload_bytes, limits)?;
    if output.len() < metadata_bytes {
        return Err(WireError::Capacity);
    }
    let mut writer = Writer::with_len(output, metadata_bytes)?;
    writer.scope(scope, envelope.sender)?;
    Ok((header, writer))
}

/// Encode control metadata into caller-owned storage without allocating.
///
/// Invalid fields or insufficient capacity leave the output unchanged. Callers
/// may send only messages actually authorized by the current consensus role.
pub fn encode_control(
    sender: NodeId,
    session: LinkSessionId,
    message: Control,
    output: &mut [u8],
) -> Result<ControlEncoding, WireError> {
    let scope = message.scope();
    validate_scope(scope)?;
    let metadata_bytes = control_bytes(message)?;
    let envelope = Envelope {
        opcode: message.opcode(),
        response: false,
        request_id: None,
        sender,
        session: Some(session),
    };
    let limits = EnvelopeLimits::default();
    let (header, mut writer) = open(envelope, (metadata_bytes, 0), scope, output, limits)?;
    match message {
        Control::PrepareOk { ack } | Control::RestOk { ack, .. } => writer.prefix(ack.durable)?,
        Control::Commit(commit) | Control::Rest { commit, .. } => {
            writer.prefix(commit.committed)?;
        }
        Control::StartViewChange(_) | Control::ExitView(_) => {}
        Control::DoViewChange(message) => election::write_report(&mut writer, message)?,
        Control::StartView(message) => election::write_start(&mut writer, message)?,
    }
    if let Some(source) = message.source() {
        writer.bytes(&source.to_bytes())?;
    }
    Ok(ControlEncoding {
        header,
        metadata_bytes,
    })
}

/// Read only the fixed group/configuration prefix of an implemented PEER
/// command. This does not authenticate the sender or validate membership, view,
/// operation hashes, or payloads. Dispatch uses it to select an actor, which must
/// still call `decode` with an independently established `PeerBinding`.
pub fn route(packet: ozzy_proto::Packet<'_>, limits: EnvelopeLimits) -> Result<Scope, WireError> {
    packet
        .envelope
        .validate_frames(packet.metadata.len(), packet.payload.len(), limits)?;
    if !matches!(
        packet.envelope.opcode,
        Opcode::ReplicaOpen
            | Opcode::ReplicaState
            | Opcode::PrepareFlow
            | Opcode::PreparePub
            | Opcode::PrepareOk
            | Opcode::Commit
            | Opcode::Rest
            | Opcode::RestOk
            | Opcode::ExitView
            | Opcode::StartViewChange
            | Opcode::DoViewChange
            | Opcode::StartView
            | Opcode::Recovery
            | Opcode::RecoveryState
            | Opcode::FetchOps
            | Opcode::Ops
            | Opcode::HistoryRetired
            | Opcode::HistoryPending
            | Opcode::SnapshotBegin
            | Opcode::SnapshotChunk
    ) {
        return Err(WireError::UnsupportedCommand);
    }
    if !matches!(
        packet.envelope.opcode,
        Opcode::PrepareFlow | Opcode::PreparePub | Opcode::Ops | Opcode::SnapshotChunk
    ) && !packet.payload.is_empty()
    {
        return Err(WireError::Payload);
    }
    Reader::new(packet.metadata).routing_scope(packet.envelope.sender)
}

/// Decode a bounded packet and reject mismatched voter/session/configuration.
///
/// This does not validate a claim against local disk state or count a quorum.
/// Old views remain recognizable so the consensus core can apply its fencing rules.
pub fn decode<'a>(
    frames: &[&'a [u8]],
    binding: PeerBinding,
    limits: WireLimits,
) -> Result<ReplicaMessage<'a>, WireError> {
    let packet = ozzy_proto::decode_packet(frames, limits.envelope)?;
    if packet.envelope.sender != binding.peer || packet.envelope.session != Some(binding.session) {
        return Err(WireError::Peer);
    }
    let mut reader = Reader::new(packet.metadata);
    let incoming = Incoming {
        scope: reader.scope(binding)?,
        envelope: packet.envelope,
        reader,
        payload: packet.payload,
    };
    match packet.envelope.opcode {
        Opcode::HistoryRetired => {
            checkpoint::decode_retired(incoming).map(ReplicaMessage::HistoryRetired)
        }
        Opcode::HistoryPending => {
            checkpoint::decode_pending(incoming).map(ReplicaMessage::HistoryPending)
        }
        Opcode::SnapshotBegin | Opcode::SnapshotChunk => {
            checkpoint::decode(incoming, binding).map(ReplicaMessage::Checkpoint)
        }
        Opcode::Recovery => recovery::decode_request(incoming)
            .map(|request| ReplicaMessage::Recovery(RecoveryMessage::Request(request))),
        Opcode::RecoveryState => recovery::decode_state(incoming, binding)
            .map(|state| ReplicaMessage::Recovery(RecoveryMessage::State(state))),
        Opcode::ReplicaOpen => flow::decode_probe(incoming)
            .map(|probe| ReplicaMessage::Flow(FlowMessage::Probe(probe))),
        Opcode::ReplicaState => flow::decode_state(incoming)
            .map(|state| ReplicaMessage::Flow(FlowMessage::State(state))),
        Opcode::FetchOps => transfer::decode_fetch(incoming, binding).map(ReplicaMessage::FetchOps),
        Opcode::Ops => transfer::decode_ops(incoming, limits).map(ReplicaMessage::Ops),
        _ => decode_uncorrelated(incoming, binding, limits),
    }
}

/// Fields after the authenticated scope, borrowing the packet frames.
struct Incoming<'a> {
    scope: Scope,
    envelope: Envelope,
    reader: Reader<'a>,
    payload: &'a [u8],
}

/// Decode normal data and control, which carry no request correlation.
fn decode_uncorrelated(
    Incoming {
        scope,
        envelope,
        mut reader,
        payload,
    }: Incoming<'_>,
    binding: PeerBinding,
    limits: WireLimits,
) -> Result<ReplicaMessage<'_>, WireError> {
    if envelope.response || envelope.request_id.is_some() {
        return Err(WireError::Correlation);
    }
    match envelope.opcode {
        Opcode::PrepareFlow => {
            let epoch = ReceiveEpoch::new(u128::from_be_bytes(reader.array()?))?;
            if binding.receive_epoch != Some(epoch) {
                return Err(FlowError::Channel.into());
            }
            prepare::decode_prepare(scope, reader, payload, limits)
                .map(|batch| ReplicaMessage::Flow(FlowMessage::Prepare { epoch, batch }))
        }
        _ if !payload.is_empty() => Err(WireError::Payload),
        opcode => decode_control(scope, opcode, reader).map(ReplicaMessage::Control),
    }
}

/// Validate the fields of `message` and return its metadata length.
fn control_bytes(message: Control) -> Result<usize, WireError> {
    Ok(match message {
        Control::PrepareOk { ack } | Control::RestOk { ack, .. } => {
            validate_prefix(ack.durable)?;
            progress_bytes(message)
        }
        Control::Commit(commit) | Control::Rest { commit, .. } => {
            validate_prefix(commit.committed)?;
            progress_bytes(message)
        }
        Control::StartViewChange(message) => {
            validate_election_view(message.scope)?;
            COMMON_BYTES
        }
        Control::ExitView(_) => COMMON_BYTES,
        Control::DoViewChange(message) => {
            election::validate_report(message)?;
            COMMON_BYTES + 16 + 8 + 40 + 40
        }
        Control::StartView(message) => {
            election::validate_start(message)?;
            COMMON_BYTES + 16 + 40 + 40
        }
    })
}

/// Metadata bytes of a commit or acknowledgment: its prefix, and the beat
/// source of a resting one.
const fn progress_bytes(message: Control) -> usize {
    if message.source().is_some() {
        COMMON_BYTES + 40 + SHARD_BYTES
    } else {
        COMMON_BYTES + 40
    }
}

fn decode_control(
    scope: Scope,
    opcode: Opcode,
    mut reader: Reader<'_>,
) -> Result<Control, WireError> {
    let message = match opcode {
        Opcode::PrepareOk | Opcode::RestOk => {
            let ack = PrepareOk {
                scope,
                durable: reader.prefix()?,
            };
            if opcode == Opcode::RestOk {
                let source = BeatSource::from_bytes(reader.array()?);
                Control::RestOk { ack, source }
            } else {
                Control::PrepareOk { ack }
            }
        }
        Opcode::Commit | Opcode::Rest => {
            let commit = Commit {
                scope,
                committed: reader.prefix()?,
            };
            if opcode == Opcode::Rest {
                let source = BeatSource::from_bytes(reader.array()?);
                Control::Rest { commit, source }
            } else {
                Control::Commit(commit)
            }
        }
        Opcode::StartViewChange => {
            validate_election_view(scope)?;
            Control::StartViewChange(StartViewChange { scope })
        }
        Opcode::ExitView => Control::ExitView(scope),
        Opcode::DoViewChange => Control::DoViewChange(election::read_report(scope, &mut reader)?),
        Opcode::StartView => Control::StartView(election::read_start(scope, &mut reader)?),
        _ => return Err(WireError::UnsupportedCommand),
    };
    reader.finish()?;
    Ok(message)
}
