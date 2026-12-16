//! Private commands carry bytes, never typed Rust values or pointers.

use super::retention::{QueueSlot, Retention};
use super::{InstallError, PortError, ReplyError, RouteError, RouteState, ServiceError};
use crate::dispatch::Class;
use crate::frontend::PublicationError;
use bytes::Bytes;
use omq_tokio::{Message, message::Payload};
use ozzy_proto::layout::Fixed;
use ozzy_proto::{
    Envelope, EnvelopeLimits, GroupId, LinkSessionId, Opcode, PartitionIncarnation, RequestId,
    directory,
};

const HEADER_BYTES: usize = 34;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Key {
    pub(super) generation: RequestId,
    pub(super) id: u64,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Status {
    Reply(Result<(), ReplyError>),
    Publication(Result<(), PublicationError>),
    Route(RouteStatus),
    Install(Result<(), InstallError>),
}

#[derive(Clone, Copy, Debug)]
pub(super) enum RouteStatus {
    Unchanged,
    Changed,
    Destination,
    Watch,
}

impl Status {
    pub(super) fn kind(self) -> u8 {
        match self {
            Self::Reply(_) => 0,
            Self::Publication(_) => 1,
            Self::Route(_) => 2,
            Self::Install(_) => 3,
        }
    }
}

pub(super) enum Action {
    /// A reply with its shard's per-destination send sequence.
    Reply(Class, Message, u64),
    Publication(Message),
    Route(RouteState),
    /// A topic page with one partition, and that partition's route.
    Install(directory::TopicPage, RouteState),
    Withdraw(GroupId, PartitionIncarnation),
}
pub(super) struct Incoming {
    pub(super) identity: Bytes,
    pub(super) key: Key,
    pub(super) action: Action,
}

struct Header {
    bytes: [u8; HEADER_BYTES],
    _slot: QueueSlot,
}
impl AsRef<[u8]> for Header {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Command content. Borrowed parts stay with the caller until queueing succeeds.
#[derive(Debug)]
pub(super) enum Body<'a> {
    Reply {
        message: &'a Message,
        /// The shard's per-destination send sequence; the dispatcher admits
        /// one destination's replies in this order.
        sequence: u64,
    },
    Publication(&'a Message),
    /// Route observation already encoded by [`route_message`].
    Route(Message),
    /// Partition already encoded by [`install_message`].
    Install(Message),
    /// Partition already encoded by [`withdraw_message`].
    Withdraw(Message),
}

impl Body<'_> {
    const fn kind(&self) -> u8 {
        match self {
            Self::Reply { .. } => 0,
            Self::Publication(_) => 1,
            Self::Route(_) => 2,
            Self::Install(_) => 3,
            Self::Withdraw(_) => 4,
        }
    }
}

pub(super) fn command(
    key: Key,
    class: Class,
    command: Body<'_>,
    slot: QueueSlot,
    retention: &Retention,
) -> Message {
    let mut header = [0; HEADER_BYTES];
    header[..16].copy_from_slice(key.generation.as_bytes());
    header[16..24].copy_from_slice(&key.id.to_be_bytes());
    header[24] = command.kind();
    header[25] = u8::from(class == Class::Control);
    if let Body::Reply { sequence, .. } = command {
        header[26..34].copy_from_slice(&sequence.to_be_bytes());
    }
    let mut body = match command {
        Body::Reply { message, .. } | Body::Publication(message) => {
            retention.message(message.clone())
        }
        Body::Route(message) | Body::Install(message) | Body::Withdraw(message) => message,
    };
    let header = Payload::from_bytes_with_retained_size(
        Bytes::from_owner(Header {
            bytes: header,
            _slot: slot,
        }),
        super::COMMAND_BYTES,
    );
    Message::multipart_payloads(
        std::iter::once(header).chain(std::iter::from_fn(|| body.pop_front_payload())),
    )
}

pub(super) fn decode(
    mut message: Message,
    generation: RequestId,
    class: Class,
) -> Result<Incoming, PortError> {
    let identity = message
        .pop_front_payload()
        .ok_or(PortError::Frames)?
        .as_bytes();
    let header = message.pop_front_payload().ok_or(PortError::Frames)?;
    let bytes: [u8; HEADER_BYTES] = header
        .as_slice()
        .try_into()
        .map_err(|_| PortError::Frames)?;
    let key = Key {
        generation: RequestId::from_bytes(bytes.array::<0, 16>()),
        id: bytes.u64_at::<16>(),
    };
    if key.generation != generation
        || key.id == 0
        || bytes[25] != u8::from(class == Class::Control)
        || !matches!(
            (bytes[24], class),
            (0 | 1, Class::Data) | (0 | 2..=4, Class::Control)
        )
    {
        return Err(PortError::Frames);
    }
    let action = match bytes[24] {
        0 if matches!(message.len(), 2 | 4) => Action::Reply(class, message, bytes.u64_at::<26>()),
        1 if message.len() == 4 => Action::Publication(message),
        2 => Action::Route(decode_route(&message)?),
        3 => decode_install(&message)?,
        4 => decode_withdraw(&message)?,
        _ => return Err(PortError::Frames),
    };
    Ok(Incoming {
        identity,
        key,
        action,
    })
}

/// Encode a valid route observation; `None` when it cannot be encoded.
pub(super) fn route_message(route: &RouteState) -> Option<Message> {
    Some(Message::multipart(route_frames(route)?))
}

/// The three frames of a route observation.
fn route_frames(route: &RouteState) -> Option<[Bytes; 3]> {
    let limits = EnvelopeLimits {
        max_metadata_bytes: 1024,
        max_payload_bytes: 0,
    };
    let mut metadata = Vec::with_capacity(256);
    let header = directory::encode_update(
        Envelope {
            opcode: Opcode::StateUpdate,
            response: false,
            request_id: None,
            sender: *route.members.first()?,
            session: Some(LinkSessionId::from_bytes([1; 16])),
        },
        &directory::Update {
            watch: RequestId::from_bytes([1; 16]),
            route: route.clone(),
        },
        &mut metadata,
        limits,
        directory::Limits::default(),
    )
    .ok()?;
    Some([
        Bytes::copy_from_slice(&header),
        Bytes::from(metadata),
        Bytes::new(),
    ])
}

fn decode_route(message: &Message) -> Result<RouteState, PortError> {
    if message.len() != 3 {
        return Err(PortError::Frames);
    }
    decode_route_parts(message, 0)
}

/// Decode the route in the three frames from `first`.
fn decode_route_parts(message: &Message, first: usize) -> Result<RouteState, PortError> {
    let limits = EnvelopeLimits {
        max_metadata_bytes: 1024,
        max_payload_bytes: 0,
    };
    let parts = [
        message.part_slice(first).ok_or(PortError::Frames)?,
        message.part_slice(first + 1).ok_or(PortError::Frames)?,
        message.part_slice(first + 2).ok_or(PortError::Frames)?,
    ];
    let packet = ozzy_proto::decode_packet(&parts, limits).map_err(|_| PortError::Frames)?;
    directory::decode_update(packet, limits, directory::Limits::default())
        .map(|update| update.route)
        .map_err(|_| PortError::Frames)
}

/// Frame limits of a topic page that holds one partition.
const PAGE_LIMITS: EnvelopeLimits = EnvelopeLimits {
    max_metadata_bytes: 64 * 1024,
    max_payload_bytes: 0,
};

/// Encode one partition's topic page and route; `None` when either cannot
/// be encoded. The route's three frames come first.
pub(super) fn install_message(page: &directory::TopicPage, route: &RouteState) -> Option<Message> {
    let route_frames = route.valid().then(|| route_frames(route)).flatten()?;
    let mut metadata = Vec::with_capacity(page.metadata_bytes().ok()?);
    let header = directory::encode_topic_page(
        Envelope {
            opcode: Opcode::StateSnapshot,
            response: true,
            request_id: Some(RequestId::from_bytes([1; 16])),
            sender: *route.members.first()?,
            session: Some(LinkSessionId::from_bytes([1; 16])),
        },
        page,
        &mut metadata,
        PAGE_LIMITS,
        directory::Limits::default(),
    )
    .ok()?;
    let page_frames = [
        Bytes::copy_from_slice(&header),
        Bytes::from(metadata),
        Bytes::new(),
    ];
    Some(Message::multipart(
        route_frames.into_iter().chain(page_frames),
    ))
}

fn decode_install(message: &Message) -> Result<Action, PortError> {
    if message.len() != 6 {
        return Err(PortError::Frames);
    }
    let route = decode_route_parts(message, 0)?;
    let parts = [
        message.part_slice(3).ok_or(PortError::Frames)?,
        message.part_slice(4).ok_or(PortError::Frames)?,
        message.part_slice(5).ok_or(PortError::Frames)?,
    ];
    let packet = ozzy_proto::decode_packet(&parts, PAGE_LIMITS).map_err(|_| PortError::Frames)?;
    let page = directory::decode_topic_page(packet, PAGE_LIMITS, directory::Limits::default())
        .map_err(|_| PortError::Frames)?;
    Ok(Action::Install(page, route))
}

/// Name one partition by group and incarnation.
pub(super) fn withdraw_message(group: GroupId, partition: PartitionIncarnation) -> Message {
    let mut bytes = [0; 32];
    bytes[..16].copy_from_slice(group.as_bytes());
    bytes[16..].copy_from_slice(partition.as_bytes());
    Message::single(Bytes::copy_from_slice(&bytes))
}

fn decode_withdraw(message: &Message) -> Result<Action, PortError> {
    let bytes: [u8; 32] = message
        .part_slice(0)
        .filter(|_| message.len() == 1)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or(PortError::Frames)?;
    Ok(Action::Withdraw(
        GroupId::from_bytes(bytes.array::<0, 16>()),
        PartitionIncarnation::from_bytes(bytes.array::<16, 16>()),
    ))
}

pub(super) fn completion(key: Key, status: Status) -> Message {
    let mut bytes = [0; 26];
    bytes[..16].copy_from_slice(key.generation.as_bytes());
    bytes[16..24].copy_from_slice(&key.id.to_be_bytes());
    bytes[24] = status.kind();
    bytes[25] = match status {
        Status::Reply(Ok(()))
        | Status::Publication(Ok(()))
        | Status::Route(RouteStatus::Unchanged)
        | Status::Install(Ok(())) => 0,
        Status::Reply(Err(error)) => match error {
            ReplyError::Peer => 1,
            ReplyError::Frames => 2,
            ReplyError::Session => 3,
            ReplyError::Class => 4,
            ReplyError::Size => 5,
            ReplyError::Full => 6,
        },
        Status::Publication(Err(error)) => match error {
            PublicationError::Source => 1,
            PublicationError::Destination => 2,
            PublicationError::Stale => 3,
            PublicationError::Full => 4,
        },
        Status::Route(RouteStatus::Changed) => 1,
        Status::Route(RouteStatus::Destination) => 2,
        Status::Route(RouteStatus::Watch) => 3,
        Status::Install(Err(error)) => match error {
            InstallError::Destination => 1,
            InstallError::Full => 2,
            InstallError::Conflict => 3,
            InstallError::Size => 4,
        },
    };
    Message::single(Bytes::copy_from_slice(&bytes))
}

pub(super) fn decode_completion(message: &Message) -> Result<(Key, Status), PortError> {
    if message.len() != 1 {
        return Err(PortError::Frames);
    }
    let bytes: [u8; 26] = message
        .part_slice(0)
        .ok_or(PortError::Frames)?
        .try_into()
        .map_err(|_| PortError::Frames)?;
    let key = Key {
        generation: RequestId::from_bytes(bytes.array::<0, 16>()),
        id: bytes.u64_at::<16>(),
    };
    let status = match (bytes[24], bytes[25]) {
        (0, 0) => Status::Reply(Ok(())),
        (0, 1) => Status::Reply(Err(ReplyError::Peer)),
        (0, 2) => Status::Reply(Err(ReplyError::Frames)),
        (0, 3) => Status::Reply(Err(ReplyError::Session)),
        (0, 4) => Status::Reply(Err(ReplyError::Class)),
        (0, 5) => Status::Reply(Err(ReplyError::Size)),
        (0, 6) => Status::Reply(Err(ReplyError::Full)),
        (1, 0) => Status::Publication(Ok(())),
        (1, 1) => Status::Publication(Err(PublicationError::Source)),
        (1, 2) => Status::Publication(Err(PublicationError::Destination)),
        (1, 3) => Status::Publication(Err(PublicationError::Stale)),
        (1, 4) => Status::Publication(Err(PublicationError::Full)),
        (2, 0) => Status::Route(RouteStatus::Unchanged),
        (2, 1) => Status::Route(RouteStatus::Changed),
        (2, 2) => Status::Route(RouteStatus::Destination),
        (2, 3) => Status::Route(RouteStatus::Watch),
        (3, 0) => Status::Install(Ok(())),
        (3, 1) => Status::Install(Err(InstallError::Destination)),
        (3, 2) => Status::Install(Err(InstallError::Full)),
        (3, 3) => Status::Install(Err(InstallError::Conflict)),
        (3, 4) => Status::Install(Err(InstallError::Size)),
        _ => return Err(PortError::Frames),
    };
    Ok((key, status))
}

pub(super) fn route_result(result: RouteStatus) -> super::RouteResult {
    match result {
        RouteStatus::Unchanged => Ok(false),
        RouteStatus::Changed => Ok(true),
        RouteStatus::Destination => Err(RouteError::Destination),
        RouteStatus::Watch => Err(RouteError::Watch(ServiceError::Watch)),
    }
}
