//! Request bodies, their reply validation, and typed rejections.

use ozzy_proto::nack::code;
use std::sync::Arc;

use omq_tokio::Message;
use ozzy_proto::layout::Fixed;
use ozzy_proto::{
    Envelope, EnvelopeLimits, LinkSessionId, Opcode, Packet, directory, group, nack, producer,
    progress, reader,
};

use super::super::BrokerLinkError;
use super::{Lease, track};

/// A control request by its command. The same value checks the reply.
#[derive(Debug, Clone)]
pub(in crate::replicated) enum Body {
    Topic(directory::TopicRequest),
    Open(producer::Open),
    Subscribe {
        subscribe: reader::Subscribe,
        /// Whether its acceptance renews the SUB's SUBSCRIBE to the live topic.
        renew: bool,
    },
    Ack(reader::Ack),
    Progress(progress::Request),
    Assign(group::AssignRequest),
    Join(Box<group::JoinRequest>),
    Inspect(Box<group::InspectRequest>),
    Delete(Box<group::DeleteRequest>),
    Unsubscribe {
        /// The only session it may go to: a subscription ends with its own.
        session: LinkSessionId,
        unsubscribe: reader::Unsubscribe,
    },
}

impl Body {
    /// The request's opcode and that of its reply.
    pub(super) fn opcodes(&self) -> (Opcode, Opcode) {
        match self {
            Self::Topic(_) => (Opcode::StateSnapshotRequest, Opcode::StateSnapshot),
            Self::Open(_) => (Opcode::OpenProducer, Opcode::ProducerOpened),
            Self::Subscribe { .. } => (Opcode::Subscribe, Opcode::Subscribed),
            Self::Ack(_) => (Opcode::Ack, Opcode::Ack),
            Self::Progress(_) => (Opcode::ProgressCommit, Opcode::ProgressCommitted),
            Self::Assign(_) => (Opcode::GroupAssign, Opcode::GroupAssigned),
            Self::Join(_) => (Opcode::GroupJoin, Opcode::GroupJoined),
            Self::Inspect(_) => (Opcode::GroupInspect, Opcode::GroupInspected),
            Self::Delete(_) => (Opcode::GroupDelete, Opcode::GroupDeleted),
            Self::Unsubscribe { .. } => (Opcode::Unsubscribe, Opcode::Unsubscribed),
        }
    }

    pub(super) fn encode(
        &self,
        envelope: Envelope,
        metadata: &mut Vec<u8>,
        limits: EnvelopeLimits,
    ) -> Result<[u8; 64], BrokerLinkError> {
        Ok(match self {
            Self::Topic(request) => directory::encode_topic_request(
                envelope,
                request,
                metadata,
                limits,
                directory::Limits::default(),
            )?,
            Self::Open(open) => producer::encode_open(envelope, *open, metadata, limits)?,
            Self::Subscribe { subscribe, .. } => {
                reader::encode_subscribe(envelope, subscribe, metadata, limits)?
            }
            Self::Ack(ack) => reader::encode_ack(envelope, *ack, metadata, limits)?,
            Self::Progress(request) => {
                progress::encode_request(envelope, *request, metadata, limits)?
            }
            Self::Assign(request) => group::encode_assign(envelope, *request, metadata, limits)?,
            Self::Join(request) => group::encode_join(envelope, request, metadata, limits)?,
            Self::Inspect(request) => group::encode_inspect(envelope, request, metadata, limits)?,
            Self::Delete(request) => group::encode_delete(envelope, request, metadata, limits)?,
            Self::Unsubscribe { unsubscribe, .. } => {
                reader::encode_unsubscribe(envelope, *unsubscribe, metadata, limits)?
            }
        })
    }

    /// Decode the reply and check it against this request. Topic pages,
    /// producer openings, and ACKs stay raw with their control slot, for the
    /// caller to check.
    pub(super) fn reply(
        &self,
        packet: Packet<'_>,
        message: &Message,
        lease: &Arc<Lease>,
        limits: EnvelopeLimits,
    ) -> Result<Reply, BrokerLinkError> {
        match self {
            Self::Subscribe { subscribe, .. } => decode_subscription(packet, subscribe, limits),
            Self::Progress(request) => {
                let confirmed = progress::decode_confirmed(packet, limits)?;
                if !confirms(request, &confirmed) {
                    return Err(BrokerLinkError::Response);
                }
                Ok(Reply::Progress(confirmed))
            }
            Self::Assign(request) => {
                let reply = group::decode_assigned(packet, limits)?;
                if !assigns(request, &reply) {
                    return Err(BrokerLinkError::Response);
                }
                Ok(Reply::Assigned(reply))
            }
            Self::Join(request) => {
                let reply = group::decode_joined(packet, limits)?;
                if reply.authority != request.authority || reply.coordinator != request.coordinator
                {
                    return Err(BrokerLinkError::Response);
                }
                Ok(Reply::Joined(reply))
            }
            Self::Inspect(request) => {
                let reply = group::decode_inspected(packet, limits)?;
                if reply.authority != request.authority || reply.coordinator != request.coordinator
                {
                    return Err(BrokerLinkError::Response);
                }
                Ok(Reply::Inspected(Box::new(reply)))
            }
            Self::Delete(request) => {
                let reply = group::decode_deleted(packet, limits)?;
                if !deletes(request, &reply) {
                    return Err(BrokerLinkError::Response);
                }
                Ok(Reply::Deleted(reply))
            }
            Self::Unsubscribe { unsubscribe, .. } => {
                if reader::decode_unsubscribed(packet, limits)? != *unsubscribe {
                    return Err(BrokerLinkError::Response);
                }
                Ok(Reply::Unsubscribed)
            }
            _ => Ok(Reply::Message(track(message, lease, true))),
        }
    }
}

/// Reader and processing cursors reserve their completion in owner storage.
/// Decode here so an idle application does not retain control-frame admission.
#[derive(Debug)]
pub(in crate::replicated) enum Reply {
    Message(Message),
    Subscribed(reader::Subscribed),
    Progress(progress::Confirmed),
    Assigned(group::AssignReply),
    Joined(group::JoinReply),
    Inspected(Box<group::Inspection>),
    Deleted(group::DeleteReply),
    Unsubscribed,
}

impl Reply {
    pub(in crate::replicated::broker_links) fn message(self) -> Result<Message, BrokerLinkError> {
        match self {
            Self::Message(message) => Ok(message),
            _ => Err(BrokerLinkError::Response),
        }
    }
}

/// Whether `confirmed` answers `request`: same authority, assignment, and
/// policy, at or past the requested cursor, else at or past the retained floor.
fn confirms(request: &progress::Request, confirmed: &progress::Confirmed) -> bool {
    confirmed.authority == request.authority
        && confirmed.assignment == request.assignment
        && confirmed.policy == request.policy
        && request
            .cursor
            .is_none_or(|cursor| confirmed.cursor >= cursor)
        && (request.cursor.is_some() || confirmed.cursor >= confirmed.retained_from)
}

/// Whether `reply` assigns exactly the requested target and plan.
fn assigns(request: &group::AssignRequest, reply: &group::AssignReply) -> bool {
    reply.authority == request.authority
        && reply.partition == request.partition
        && reply.group == request.group
        && reply.member == request.member
        && reply.plan_revision == request.plan_revision
        && reply.policy == request.policy
}

/// Whether `reply` deletes the requested group, under the requested
/// configuration at the requested view or a later one.
fn deletes(request: &group::DeleteRequest, reply: &group::DeleteReply) -> bool {
    reply.authority.group_id == request.authority.group_id
        && reply.authority.config_epoch == request.authority.config_epoch
        && reply.authority.view >= request.authority.view
        && reply.coordinator == request.coordinator
        && reply.group == request.group
}

pub(super) fn decode_subscription(
    packet: Packet<'_>,
    subscribe: &reader::Subscribe,
    limits: EnvelopeLimits,
) -> Result<Reply, BrokerLinkError> {
    let selected = reader::decode_subscribed(packet, limits)?;
    if selected.subscription != subscribe.subscription
        || selected.source != subscribe.source
        || matches!(subscribe.start, reader::Start::Offset(offset) if offset != selected.resolved_offset)
        || selected.confirmed_end < selected.resolved_offset
    {
        return Err(BrokerLinkError::Response);
    }
    Ok(Reply::Subscribed(selected))
}

/// The typed error of a NACK. A `reader_request` has three codes whose detail
/// says where to go on; such a code without its detail is a broken reply.
pub(super) fn reader_rejection(
    reply: nack::Nack<'_>,
    reader_request: bool,
    hint: Option<nack::AuthorityHint>,
) -> BrokerLinkError {
    let offset = <[u8; 8]>::try_from(reply.detail)
        .ok()
        .map(|bytes| ozzy_proto::Offset::new(u64::from_be_bytes(bytes)));
    let range = <[u8; 16]>::try_from(reply.detail).ok();
    if reader_request
        && reply.code == code::RETENTION_GAP
        && let Some(earliest) = offset
    {
        BrokerLinkError::RetentionGap { earliest }
    } else if reader_request
        && reply.code == code::RECORD_MISSING
        && let Some(earliest) = offset
    {
        BrokerLinkError::Seek(ozzy_core::reader::seek::SeekError::NotFound { earliest })
    } else if reader_request
        && reply.code == code::RECORD_AMBIGUOUS
        && let Some(range) = range
    {
        BrokerLinkError::Seek(ozzy_core::reader::seek::SeekError::Ambiguous {
            first: ozzy_proto::Offset::new(range.u64_at::<0>()),
            last: ozzy_proto::Offset::new(range.u64_at::<8>()),
        })
    } else if reader_request
        && matches!(
            reply.code,
            code::RETENTION_GAP | code::RECORD_MISSING | code::RECORD_AMBIGUOUS
        )
    {
        BrokerLinkError::Response
    } else {
        BrokerLinkError::Rejected {
            code: reply.code,
            retry: reply.retry,
            hint,
        }
    }
}

/// The typed error of a NACK to a group request. A fenced member and a start
/// outside retained history are errors of their own.
pub(super) fn group_rejection(
    reply: nack::Nack<'_>,
    hint: Option<nack::AuthorityHint>,
) -> BrokerLinkError {
    match reply.code {
        nack::code::FENCED
            if reply.retry == nack::RetryClass::Permanent && reply.detail.is_empty() =>
        {
            BrokerLinkError::Progress(super::super::super::ProgressError::Fenced)
        }
        nack::code::INVALID_POSITION if reply.retry == nack::RetryClass::Permanent => {
            match group::InitialPosition::decode(reply.detail) {
                Ok(detail) => BrokerLinkError::InitialPosition(detail),
                Err(_) => BrokerLinkError::Response,
            }
        }
        nack::code::FENCED | nack::code::INVALID_POSITION => BrokerLinkError::Response,
        _ => reader_rejection(reply, false, hint),
    }
}

/// The typed error of a NACK to a progress commit: a fenced assignment, or a
/// cursor that retention has passed.
pub(super) fn progress_rejection(
    request: progress::Request,
    reply: nack::Nack<'_>,
    hint: Option<nack::AuthorityHint>,
) -> BrokerLinkError {
    if !matches!(reply.code, code::FENCED | code::HISTORY_EXPIRED) {
        return reader_rejection(reply, false, hint);
    }
    if reply.retry != nack::RetryClass::Permanent {
        return BrokerLinkError::Response;
    }
    let error = if reply.code == code::FENCED && reply.detail.is_empty() {
        super::super::super::ProgressError::Fenced
    } else if reply.code == code::HISTORY_EXPIRED {
        let Ok(expired) = progress::HistoryExpired::decode(reply.detail) else {
            return BrokerLinkError::Response;
        };
        if request
            .cursor
            .is_some_and(|cursor| cursor != expired.cursor)
        {
            return BrokerLinkError::Response;
        }
        super::super::super::ProgressError::HistoryExpired {
            cursor: expired.cursor,
            retained_from: expired.retained_from,
        }
    } else {
        return BrokerLinkError::Response;
    };
    BrokerLinkError::Progress(error)
}
