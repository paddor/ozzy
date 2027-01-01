//! Reply routing from the shared broker receivers to logical APPEND writers.

use super::budget::{Budget, Lease};
use super::{AppendLinkLimits, StateSignal, track};
use omq_tokio::Message;
use ozzy_proto::{LinkSessionId, NodeId, Opcode, Packet, RequestId};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    rc::Rc,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::mpsc;

/// The reply lane of one logical writer, from the links' receiver to its
/// [`Connection`](super::Connection).
#[derive(Debug)]
pub(super) struct Stream {
    /// Names the writer among those of its owner, not a request.
    pub(super) id: RequestId,
    pub(super) sender: mpsc::Sender<Message>,
    /// Rings for each reply, queued or lost.
    pub(super) ready: StateSignal,
    /// The link session was fenced, or a reply got lost. The writer selects a
    /// session again, which clears it.
    pub(super) failed: AtomicBool,
    /// The writer's own storage in the budget. Its replies hold it too.
    pub(super) memory: Arc<Lease>,
}

/// One APPEND request on the wire, by its request ID.
#[derive(Debug)]
pub(super) struct Request {
    pub(super) stream: Weak<Stream>,
    /// `Stream::id` of the writer that sent it.
    pub(super) writer: RequestId,
    /// Where it went. A reply from elsewhere is dropped.
    pub(super) broker: NodeId,
    pub(super) session: LinkSessionId,
    /// The sequence after its last record. A confirmed prefix up to here
    /// retires the request.
    pub(super) end: u64,
    /// A broker may confirm a request in parts, at most one for each record,
    /// and refuse the rest. One more reply than that fails the stream: the
    /// lane has room for no more.
    pub(super) remaining_replies: usize,
    pub(super) lease: Arc<Lease>,
}

#[derive(Debug)]
pub(in crate::replicated::broker_links) struct Registry {
    pub(super) budget: Arc<Budget>,
    thread: std::thread::ThreadId,
}

/// Correlations never leave the SDK executor. Public handles retain only budgets.
#[derive(Clone, Debug)]
pub(in crate::replicated::broker_links) struct Owner {
    pub(super) budget: Arc<Budget>,
    pub(super) local: Rc<Local>,
}

/// What the writers of one SDK owner share.
#[derive(Debug, Default)]
pub(super) struct Local {
    pub(super) requests: RefCell<BTreeMap<RequestId, Request>>,
    pub(super) buffers: RefCell<TurnBuffers>,
}

/// Buffers that a writer needs within one turn only. A client may write to
/// hundreds of partitions, and each is a writer of its own.
#[derive(Debug, Default)]
pub(in crate::replicated) struct TurnBuffers {
    pub(in crate::replicated) frames: crate::native_frames::ControlFrames,
    pub(in crate::replicated) metadata: Vec<u8>,
    pub(in crate::replicated) incoming: Vec<Message>,
}

type LocalOwners = BTreeMap<usize, std::rc::Weak<Local>>;

thread_local! {
    // Cold bootstrap lookup only. Drivers retain their owner directly afterward.
    // Weak entries retain no requests, leases, sockets, or SDK runtime.
    static OWNERS: RefCell<LocalOwners> = const { RefCell::new(BTreeMap::new()) };
}

impl Registry {
    pub(in crate::replicated::broker_links) fn new(limits: Option<AppendLinkLimits>) -> Self {
        Self {
            budget: Arc::new(Budget::new(limits)),
            thread: std::thread::current().id(),
        }
    }

    pub(in crate::replicated::broker_links) fn owner(&self) -> Owner {
        assert_eq!(
            self.thread,
            std::thread::current().id(),
            "APPEND state left its SDK owner"
        );
        let key = Arc::as_ptr(&self.budget) as usize;
        let local = OWNERS.with(|owners| {
            let mut owners = owners.borrow_mut();
            owners.retain(|_, owner| owner.strong_count() != 0);
            if let Some(owner) = owners.get(&key).and_then(std::rc::Weak::upgrade) {
                owner
            } else {
                let owner = Rc::new(Local::default());
                owners.insert(key, Rc::downgrade(&owner));
                owner
            }
        });
        Owner {
            budget: self.budget.clone(),
            local,
        }
    }
}

impl Owner {
    /// Drop every request to `broker`, whose link session ended, and fail the
    /// writers that sent them. Unconfirmed records go out again on the next
    /// session.
    pub(in crate::replicated::broker_links) fn fence(&self, broker: NodeId) {
        self.local.requests.borrow_mut().retain(|_, request| {
            if request.broker != broker {
                return true;
            }
            if let Some(stream) = request.stream.upgrade() {
                stream.failed.store(true, Ordering::Release);
            }
            false
        });
    }

    /// Drop the requests of `writer` that end at `confirmed` or before, or all
    /// of them without one. Later replies to them go nowhere.
    pub(super) fn forget(&self, writer: RequestId, confirmed: Option<u64>) {
        self.local.requests.borrow_mut().retain(|_, request| {
            request.writer != writer || confirmed.is_some_and(|end| request.end > end)
        });
    }

    /// Single physical receiver never waits for one logical writer's queue.
    /// Canonical authority, writer identity, and offsets stay driver checks.
    /// Returns whether `packet` names a request here, even if it was dropped.
    pub(in crate::replicated::broker_links) fn receive(
        &self,
        broker: NodeId,
        message: &Message,
        packet: Packet<'_>,
    ) -> bool {
        let Some(id) = packet.envelope.request_id else {
            return false;
        };
        let mut requests = self.local.requests.borrow_mut();
        let Some(request) = requests.get_mut(&id) else {
            return false;
        };
        if request.broker != broker
            || packet.envelope.session != Some(request.session)
            || !packet.envelope.response
            || !matches!(packet.envelope.opcode, Opcode::Appended | Opcode::Nack)
            || !packet.payload.is_empty()
        {
            return true;
        }
        let Some(stream) = request.stream.upgrade() else {
            return true;
        };
        if request.remaining_replies == 0 {
            stream.failed.store(true, Ordering::Release);
            stream.ready.notify_changed();
            return true;
        }
        request.remaining_replies -= 1;
        let lease = request.lease.clone();
        drop(requests);
        let response = track(message, &lease, Some(&stream.memory), true);
        if stream.sender.try_send(response).is_err() {
            stream.failed.store(true, Ordering::Release);
        }
        stream.ready.notify_changed();
        true
    }
}
