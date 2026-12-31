//! How a runtime topic partition comes within clients' reach and leaves
//! it: the dispatcher installs and withdraws it on this shard's request.

use super::logs::RuntimeLogs;
use super::{State, failure};
use crate::StartupError;
use crate::logs::{CreateError, LogSetup, group};
use ozzy_config::{LogRecord, LogState, RecordedTopic};
use ozzy_proto::{
    GroupId, PartitionIncarnation,
    directory::{RouteState, TopicPage},
};
use ozzy_runtime::{
    dispatch::{Error as Admission, SendFailure},
    frontend::{InstallResult, Pending, Port, PortError},
    log::Log,
    replica_actor::{PartitionActors, TopicTopology},
};
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::sync::oneshot;

/// Where the answer to a creation goes.
pub(super) type Reply = oneshot::Sender<Result<(), CreateError>>;

/// A topic partition whose actor runs on the shard and that the
/// dispatcher does not serve yet.
pub(super) struct Arrival {
    pub(super) group: GroupId,
    pub(super) incarnation: PartitionIncarnation,
    /// The topic header and this partition alone.
    pub(super) page: TopicPage,
    /// The state of the partition the dispatcher was sent with it. The
    /// actor can be in an older view once the answer is there.
    sent: Option<RouteState>,
    /// The partition's handle, published once clients reach it.
    pub(super) log: Log,
}

impl Arrival {
    /// The topic partition of `record`, whose actor runs, with handle
    /// `log`.
    pub(super) fn new(
        setup: &LogSetup,
        record: &LogRecord,
        log: Log,
    ) -> Result<Self, StartupError> {
        let page = setup.page(record)?;
        Ok(Self {
            group: group(record),
            incarnation: PartitionIncarnation::from_bytes(*record.incarnation.as_bytes()),
            page: page.ok_or_else(|| failure("not a topic partition"))?,
            sent: None,
            log,
        })
    }
}

enum Request {
    /// With the reply of the creation, or none for a partition opened
    /// again at start.
    Install(Box<Arrival>, Option<Reply>),
    Withdraw(GroupId, PartitionIncarnation),
}

/// An install the dispatcher answered.
pub(super) struct Answered {
    pub(super) arrival: Box<Arrival>,
    pub(super) reply: Option<Reply>,
    pub(super) result: InstallResult,
}

/// The shard's requests to the dispatcher for its topic partitions, sent
/// one at a time in the order they were made, and the topic shapes the
/// partitions' coordinators share.
#[derive(Default)]
pub(super) struct Reaches {
    /// Requests not sent yet, oldest first.
    waiting: VecDeque<Request>,
    /// The request the dispatcher has not answered yet.
    sent: Option<(Request, Pending<InstallResult>)>,
    /// Port capacity the next request waits for.
    capacity: Option<Pin<Box<dyn Future<Output = ()>>>>,
    /// The shape of each topic with a partition on this shard, by topic ID.
    topologies: BTreeMap<uuid::Uuid, Arc<TopicTopology>>,
    /// Partitions opened at start that the dispatcher does not serve yet.
    starting: usize,
}

impl Reaches {
    /// The shape of `topic`, shared by its partitions on this shard. Those that
    /// know of fewer partitions keep the shape they have.
    pub(super) fn topology(&mut self, topic: &RecordedTopic) -> Arc<TopicTopology> {
        let made = || Arc::new(crate::logs::topology(topic));
        let shape = self.topologies.entry(topic.id).or_insert_with(made);
        if shape.partitions.len() < topic.partitions as usize {
            *shape = made();
        }
        shape.clone()
    }

    /// Forget the shape of topic `id` once no partition here uses it.
    pub(super) fn release(&mut self, id: uuid::Uuid) {
        if let Some(shape) = self.topologies.get(&id)
            && Arc::strong_count(shape) == 1
        {
            self.topologies.remove(&id);
        }
    }

    /// Ask the dispatcher to serve `arrival` to clients. `reply` is that
    /// of its creation; a partition opened at start has none, and the
    /// start waits for it.
    pub(super) fn install(&mut self, arrival: Arrival, reply: Option<Reply>) {
        self.starting += usize::from(reply.is_none());
        self.waiting
            .push_back(Request::Install(Box::new(arrival), reply));
    }

    /// Whether every partition opened at start is back within clients'
    /// reach.
    pub(super) fn settled(&self) -> bool {
        self.starting == 0
    }

    /// Ask the dispatcher to take a partition away from clients.
    pub(super) fn withdraw(&mut self, group: GroupId, incarnation: PartitionIncarnation) {
        self.waiting
            .push_back(Request::Withdraw(group, incarnation));
    }

    /// Send the oldest request once the last one is answered and the port
    /// has room. Returns an install the dispatcher answered; `None` once
    /// nothing more can happen in this turn.
    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        port: &mut Port,
        actors: &PartitionActors,
    ) -> Result<Option<Answered>, StartupError> {
        loop {
            if let Some((request, mut pending)) = self.sent.take() {
                let Poll::Ready(result) = Pin::new(&mut pending).poll(cx) else {
                    self.sent = Some((request, pending));
                    return Ok(None);
                };
                let result = result.map_err(failure)?;
                match request {
                    Request::Install(arrival, reply) => {
                        if reply.is_none() {
                            self.starting = self.starting.saturating_sub(1);
                        }
                        return Ok(Some(Answered {
                            arrival,
                            reply,
                            result,
                        }));
                    }
                    // A partition the dispatcher never served is gone too.
                    Request::Withdraw(..) => continue,
                }
            }
            if let Some(wait) = &mut self.capacity {
                if wait.as_mut().poll(cx).is_pending() {
                    return Ok(None);
                }
                self.capacity = None;
            }
            let Some(mut request) = self.waiting.pop_front() else {
                return Ok(None);
            };
            let generation = port.generation();
            let sent = match &mut request {
                Request::Install(arrival, _) => {
                    let route = actors
                        .route_state(arrival.group, arrival.incarnation)
                        .ok_or_else(|| failure("topic partition without route state"))?;
                    port.try_install(&arrival.page, arrival.sent.insert(route))
                }
                Request::Withdraw(group, incarnation) => port.try_withdraw(*group, *incarnation),
            };
            match sent {
                Ok(pending) => self.sent = Some((request, pending)),
                Err(PortError::Admission(SendFailure::Admission(Admission::Full))) => {
                    self.waiting.push_front(request);
                    let mut wait = Box::pin(port.changed_after(generation));
                    if wait.as_mut().poll(cx).is_pending() {
                        self.capacity = Some(wait);
                        return Ok(None);
                    }
                }
                Err(error) => return Err(failure(error)),
            }
        }
    }
}

impl State {
    /// Send the waiting requests of this shard's topic partitions to the
    /// dispatcher and apply its answers: an installed partition gets its
    /// routes published and is ready.
    pub(super) fn poll_reach(
        &mut self,
        cx: &mut Context<'_>,
        port: &mut Port,
    ) -> Result<(), StartupError> {
        let Some(mut runtime) = self.runtime.take() else {
            return Ok(());
        };
        let result = self.apply_reach(&mut runtime, cx, port);
        runtime.announce_settled();
        self.runtime = Some(runtime);
        result
    }

    fn apply_reach(
        &mut self,
        runtime: &mut RuntimeLogs,
        cx: &mut Context<'_>,
        port: &mut Port,
    ) -> Result<(), StartupError> {
        while let Some(answered) = runtime.reach.poll(cx, port, &self.actors)? {
            let Answered {
                arrival,
                reply,
                result,
            } = answered;
            let Arrival {
                group, sent, log, ..
            } = *arrival;
            let published = result.map_err(failure).and_then(|()| {
                let leads = self.leads.as_mut();
                let leads = leads.ok_or_else(|| failure("shard without a publisher"))?;
                let sent = sent.ok_or_else(|| failure("install without a route state"))?;
                leads.insert(&self.actors, sent)
            });
            match (published, reply) {
                (Ok(()), reply) => {
                    runtime.records.mark(group, LogState::Ready, Some(log));
                    if let Some(reply) = reply {
                        drop(reply.send(Ok(())));
                    }
                }
                // The partition stays recorded as creating until a restart
                // tries again.
                (Err(error), Some(reply)) => {
                    drop(reply.send(Err(CreateError::Failed(error.to_string()))));
                }
                // A partition recorded at start must come back.
                (Err(error), None) => return Err(error),
            }
        }
        Ok(())
    }
}
