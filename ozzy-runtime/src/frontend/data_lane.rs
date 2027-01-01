//! Bounded dispatcher/shard handoff over OMQ inproc DEALER/ROUTER.
//! A binary metadata frame precedes the unchanged native frames. Every dequeue
//! returns its count and bytes to the sender; one further maximum frame backs
//! the shard's pending slot.

use super::{Binding, Kind, Placement, Routed, inproc::Inbox};
use crate::{
    OnWake,
    dispatch::Class,
    signal::{CloseSignal, Closed, StateSignal},
};
use bytes::Bytes;
use omq_tokio::{Context, Message, Options, Socket, TrySendError};
use ozzy_proto::layout::Fixed;
use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Poll, ready},
    time::Duration,
};

/// A routed frame whose authority is rechecked on the destination shard.
#[derive(Debug)]
pub struct DataInput {
    /// Established dispatch-time session.
    pub binding: Binding,
    /// Checked partition and broker-local placement.
    pub route: Routed,
    /// Intact native header, metadata and payload with identity prefix.
    pub message: Message,
}

/// Room the shard gave back that the sender has not counted yet.
#[derive(Debug, Default)]
struct Returned {
    bytes: AtomicUsize,
    slots: AtomicUsize,
    changed: StateSignal,
}

/// Nonblocking dispatcher-owned sender for one kind/class queue.
#[derive(Debug)]
pub struct DataSender {
    socket: Socket,
    _context: Context,
    returned: Arc<Returned>,
    closed: CloseSignal,
    shard: u32,
    kind: Kind,
    class: Class,
    maximum_retained_bytes: usize,
    /// Bytes and messages sent, less what the shard has returned as of the last
    /// `try_send`.
    queued_bytes: usize,
    queued_slots: usize,
    slots: usize,
    /// Most `queued_bytes`: the lane's budget without the message that the
    /// shard holds after dequeuing it.
    queue_bytes: usize,
}

/// Shard-owned receiver. OMQ owns queueing and readiness.
#[derive(Debug)]
pub struct DataReceiver {
    inbox: Inbox,
    _context: Context,
    returned: Arc<Returned>,
    closed: CloseSignal,
    /// Ends once the sender closed.
    ended: OnWake<Pin<Box<Closed>>>,
}

/// Original input is returned unchanged when it cannot enter the queue.
#[derive(Debug)]
pub enum DataSendError {
    /// Queue count or retained bytes are full.
    Full(DataInput),
    /// Destination closed.
    Closed(DataInput),
    /// Backing exceeds the configured maximum.
    Oversized(DataInput),
    /// Wrong destination, kind or class.
    Invalid(DataInput),
}

/// Invalid bounds, local transport failure or ended destination.
#[derive(Debug, thiserror::Error)]
pub enum DataLaneError {
    /// Bounds cannot back both the queue and its pending frame.
    #[error("invalid shard queue capacity")]
    Capacity,
    /// Either owner ended.
    #[error("shard queue closed")]
    Closed,
    /// Invalid internal framing.
    #[error("invalid inproc shard message")]
    Frame,
    /// Local socket setup or operation failed.
    #[error(transparent)]
    Transport(#[from] omq_tokio::Error),
}

/// Queue bounds of one data or control lane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DataLaneLimits {
    /// Queued message count.
    pub slots: usize,
    /// Largest retained backing of one message.
    pub maximum_retained_bytes: usize,
    /// Retained bytes of the queue plus one pending message.
    pub retained_budget_bytes: usize,
}

/// Construct once at startup on the broker's existing owned OMQ context.
/// Fixed slots also bound the small routing metadata allocations. Payload bytes
/// remain charged by received backing, independent of native frame lengths.
pub fn data_channel(
    context: &Context,
    shard: u32,
    kind: Kind,
    class: Class,
    limits: DataLaneLimits,
) -> Result<(DataSender, DataReceiver), DataLaneError> {
    let DataLaneLimits {
        slots,
        maximum_retained_bytes,
        retained_budget_bytes,
    } = limits;
    if context.io_threads() == 0
        || slots == 0
        || slots > 65536
        || maximum_retained_bytes == 0
        || maximum_retained_bytes
            .checked_mul(2)
            .is_none_or(|bytes| bytes > retained_budget_bytes)
    {
        return Err(DataLaneError::Capacity);
    }
    let options = Options::default()
        .send_hwm(slots as u32)
        .recv_hwm(slots as u32)
        .max_message_size(maximum_retained_bytes.saturating_add(1024))
        .linger(Duration::ZERO);
    let (sender, receiver) = super::inproc::pair(context, options)?;
    let closed = CloseSignal::default();
    let returned = Arc::new(Returned::default());
    Ok((
        DataSender {
            socket: sender,
            _context: context.clone(),
            returned: returned.clone(),
            closed: closed.clone(),
            shard,
            kind,
            class,
            maximum_retained_bytes,
            queued_bytes: 0,
            queued_slots: 0,
            slots,
            queue_bytes: retained_budget_bytes - maximum_retained_bytes,
        },
        DataReceiver {
            inbox: Inbox::new(receiver),
            _context: context.clone(),
            returned,
            closed,
            ended: OnWake::default(),
        },
    ))
}

impl DataSender {
    pub(crate) fn shard(&self) -> u32 {
        self.shard
    }
    pub(crate) fn kind(&self) -> Kind {
        self.kind
    }
    pub(crate) fn class(&self) -> Class {
        self.class
    }
    /// Capture before trying admission. Only a dequeue or close makes room.
    pub fn space_generation(&self) -> u64 {
        self.returned.changed.generation()
    }
    /// Completes once the shard dequeued after `generation`, or closed.
    pub fn space_changed_after(
        &self,
        generation: u64,
    ) -> impl std::future::Future<Output = ()> + use<> {
        let returned = self.returned.clone();
        let closed = self.closed.closed();
        async move {
            tokio::select! {
                () = returned.changed.changed_after(generation) => {},
                () = closed => {},
            }
        }
    }
    /// Transfer one intact input or keep its ownership with the caller.
    #[expect(
        clippy::result_large_err,
        reason = "pressure returns the original input"
    )]
    pub fn try_send(
        &mut self,
        input: DataInput,
        retained_bytes: usize,
    ) -> Result<(), DataSendError> {
        if input.binding.kind != self.kind
            || input.route.class != self.class
            || input.route.placement.shard != self.shard
            || (self.class == Class::Data
                && self.kind == Kind::Client
                && input.route.writer.is_none())
            || (self.kind == Kind::Broker && input.route.writer.is_some())
        {
            return Err(DataSendError::Invalid(input));
        }
        if retained_bytes > self.maximum_retained_bytes
            || retained_bytes
                < input
                    .message
                    .max_message_size_len()
                    .saturating_add(std::mem::size_of::<Message>())
        {
            return Err(DataSendError::Oversized(input));
        }
        if self.closed.is_closed() {
            return Err(DataSendError::Closed(input));
        }
        self.queued_bytes -= self.returned.bytes.swap(0, Ordering::AcqRel);
        self.queued_slots -= self.returned.slots.swap(0, Ordering::AcqRel);
        if self.queued_slots == self.slots || retained_bytes > self.queue_bytes - self.queued_bytes
        {
            return Err(DataSendError::Full(input));
        }
        let header = encode(&input, retained_bytes);
        let message = Message::with_prefix(Bytes::copy_from_slice(&header), input.message.clone());
        match self.socket.try_send(message) {
            Ok(()) => {
                self.queued_bytes += retained_bytes;
                self.queued_slots += 1;
                Ok(())
            }
            Err(TrySendError::Full(_)) => Err(DataSendError::Full(input)),
            Err(TrySendError::Closed) => Err(DataSendError::Closed(input)),
            Err(TrySendError::Error(_)) => Err(DataSendError::Invalid(input)),
        }
    }
}

impl DataReceiver {
    /// Dequeue one frame. Its pending slot remains separately backed.
    pub fn try_recv(&mut self) -> Result<Option<DataInput>, DataLaneError> {
        match self.inbox.try_recv() {
            Ok(message) => {
                let (input, retained_bytes) = decode(message)?;
                self.returned.credit(retained_bytes);
                Ok(Some(input))
            }
            Err(omq_tokio::Error::WouldBlock) if self.closed.is_closed() => {
                Err(DataLaneError::Closed)
            }
            Err(omq_tokio::Error::WouldBlock) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
    /// Whether `try_recv` has an input. A pending lane wakes `cx` for the
    /// next one, and when the sender closes.
    pub fn poll_ready(&mut self, cx: &std::task::Context<'_>) -> Poll<Result<(), DataLaneError>> {
        let Self { closed, ended, .. } = self;
        if ended.poll(cx, || Box::pin(closed.closed())).is_ready() {
            return Poll::Ready(Err(DataLaneError::Closed));
        }
        ready!(self.inbox.poll_ready(cx))?;
        Poll::Ready(Ok(()))
    }
}
impl Drop for DataSender {
    fn drop(&mut self) {
        self.closed.close();
    }
}
impl Drop for DataReceiver {
    fn drop(&mut self) {
        self.closed.close();
    }
}

impl Returned {
    /// Give one dequeued input's room back.
    fn credit(&self, bytes: usize) {
        self.bytes.fetch_add(bytes, Ordering::Release);
        self.slots.fetch_add(1, Ordering::Release);
        self.changed.notify_changed();
    }
}

const HEADER_BYTES: usize = 95;
fn encode(input: &DataInput, retained: usize) -> [u8; HEADER_BYTES] {
    let mut bytes = [0u8; HEADER_BYTES];
    bytes[0] = u8::from(input.binding.kind == Kind::Broker);
    bytes[1] = u8::from(input.route.class == Class::Control);
    bytes[2] = u8::from(input.route.writer.is_some());
    bytes[3..19].copy_from_slice(input.binding.peer.as_bytes());
    bytes[19..35].copy_from_slice(input.binding.session.as_bytes());
    bytes[35..51].copy_from_slice(input.route.placement.group.as_bytes());
    bytes[51..67].copy_from_slice(input.route.placement.partition.as_bytes());
    bytes[67..71].copy_from_slice(&input.route.placement.shard.to_be_bytes());
    if let Some(writer) = input.route.writer {
        bytes[71..87].copy_from_slice(writer.as_bytes());
    }
    bytes[87..95].copy_from_slice(&(retained as u64).to_be_bytes());
    bytes
}
/// An input and its retained bytes.
fn decode(mut message: Message) -> Result<(DataInput, usize), DataLaneError> {
    let _identity = message.pop_front_payload().ok_or(DataLaneError::Frame)?;
    let header = message
        .pop_front_payload()
        .ok_or(DataLaneError::Frame)?
        .as_bytes();
    let bytes: [u8; HEADER_BYTES] = header
        .as_ref()
        .try_into()
        .map_err(|_| DataLaneError::Frame)?;
    if bytes[..3].iter().any(|&byte| byte > 1) {
        return Err(DataLaneError::Frame);
    }
    let retained = usize::try_from(bytes.u64_at::<87>()).map_err(|_| DataLaneError::Frame)?;
    let input = DataInput {
        binding: Binding {
            kind: if bytes[0] == 1 {
                Kind::Broker
            } else {
                Kind::Client
            },
            peer: ozzy_proto::NodeId::from_bytes(bytes.array::<3, 16>()),
            session: ozzy_proto::LinkSessionId::from_bytes(bytes.array::<19, 16>()),
        },
        route: Routed {
            class: if bytes[1] == 1 {
                Class::Control
            } else {
                Class::Data
            },
            writer: (bytes[2] == 1)
                .then(|| ozzy_proto::ProducerId::from_bytes(bytes.array::<71, 16>())),
            placement: Placement {
                group: ozzy_proto::GroupId::from_bytes(bytes.array::<35, 16>()),
                partition: ozzy_proto::PartitionIncarnation::from_bytes(bytes.array::<51, 16>()),
                shard: bytes.u32_at::<67>(),
            },
        },
        message,
    };
    Ok((input, retained))
}

#[cfg(test)]
mod tests;
