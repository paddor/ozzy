//! The broker handle's side of runtime logs and runtime topics.

use super::Broker;
use crate::logs::{
    Command, CreateError, Creation, DeleteError, LogSetup, LogSpec, LogState, LogTable, TopicRef,
    TopicSpec, TopicStatus,
};
use ozzy_proto::{GroupId, TopicId};
use std::{collections::BTreeMap, future::Future, sync::Arc};
use tokio::sync::{mpsc, oneshot};

/// What the broker handle keeps to reach its shards' runtime logs.
#[derive(Debug)]
pub(super) struct LogHandles {
    pub(super) setup: Option<Arc<LogSetup>>,
    pub(super) lanes: BTreeMap<u32, mpsc::Sender<Command>>,
    pub(super) table: LogTable,
}

/// Why a command did not reach its shard.
enum Unsent {
    Disabled,
    Unplaced(String),
    Busy,
    Stopped,
}

impl LogHandles {
    /// Queue the command `build` makes for log `id` on the shard that owns
    /// it, and return where its answer arrives.
    fn send<T>(
        &self,
        id: GroupId,
        build: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> Result<oneshot::Receiver<T>, Unsent> {
        let setup = self.setup.as_ref().ok_or(Unsent::Disabled)?;
        let shard = setup
            .shard(id)
            .map_err(|error| Unsent::Unplaced(error.to_string()))?;
        let lane = self.lanes.get(&shard).ok_or(Unsent::Stopped)?;
        let (reply, answer) = oneshot::channel();
        lane.try_send(build(reply)).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => Unsent::Busy,
            mpsc::error::TrySendError::Closed(_) => Unsent::Stopped,
        })?;
        Ok(answer)
    }

    /// The shard lane of log or partition `id`.
    fn lane(&self, setup: &LogSetup, id: GroupId) -> Result<mpsc::Sender<Command>, Unsent> {
        let shard = setup
            .shard(id)
            .map_err(|error| Unsent::Unplaced(error.to_string()))?;
        self.lanes.get(&shard).cloned().ok_or(Unsent::Stopped)
    }

    /// Check `spec`, reserve its partitions, and name each partition with
    /// the lane of its shard.
    fn admit_topic(&self, spec: &TopicSpec) -> Result<Vec<(Lane, Creation)>, CreateError> {
        let setup = self.setup.as_ref().ok_or(CreateError::Disabled)?;
        let class = setup.topics.ok_or(CreateError::Disabled)?;
        if spec.partitions == 0 {
            return Err(CreateError::Invalid("a topic has at least one partition"));
        }
        if spec.partitions as usize > class.max_partitions {
            return Err(CreateError::Full);
        }
        // One partition stands for all: they differ in number and IDs.
        let first = spec.creation(0);
        setup.record(&first, uuid::Uuid::nil())?;
        let topic = first.topic.as_ref().map(TopicRef::of);
        let topic = topic.ok_or(CreateError::Invalid("a topic partition names its topic"))?;
        let partitions = (0..spec.partitions)
            .map(|number| {
                let creation = spec.creation(number);
                let lane = self
                    .lane(setup, creation.id)
                    .map_err(|unsent| match unsent {
                        Unsent::Unplaced(reason) => CreateError::Failed(reason),
                        Unsent::Disabled | Unsent::Busy | Unsent::Stopped => CreateError::Stopped,
                    })?;
                Ok((lane, creation))
            })
            .collect::<Result<Vec<_>, CreateError>>()?;
        let groups: Vec<_> = partitions.iter().map(|(_, creation)| creation.id).collect();
        self.table.admit_topic(&class, &topic, &groups)?;
        Ok(partitions)
    }

    /// The partitions this broker holds of topic `id`, each with the lane
    /// of its shard.
    fn topic_lanes(&self, id: TopicId) -> Result<Vec<(Lane, GroupId)>, DeleteError> {
        let setup = self.setup.as_ref().ok_or(DeleteError::Unknown)?;
        let groups = self.table.topic_groups(id)?;
        let lanes = groups.into_iter().map(|group| {
            let lane = self.lane(setup, group).map_err(|unsent| match unsent {
                Unsent::Unplaced(reason) => DeleteError::Failed(reason),
                Unsent::Disabled | Unsent::Busy | Unsent::Stopped => DeleteError::Stopped,
            })?;
            Ok((lane, group))
        });
        lanes.collect()
    }
}

/// One shard's command lane.
type Lane = mpsc::Sender<Command>;

impl Broker {
    /// Create this broker's copy of a log. The embedder gives every member
    /// the same spec; a replicated log elects once two copies exist. A log
    /// that is ready with the same spec answers `Ok` again. Dropping the
    /// future does not cancel a creation that was queued.
    ///
    /// # Errors
    ///
    /// See [`CreateError`]. After `Busy` the same call may be repeated.
    pub fn create_log(
        &self,
        spec: LogSpec,
    ) -> impl Future<Output = Result<(), CreateError>> + Send + 'static + use<> {
        let id = spec.id;
        let creation = Box::new(spec.into());
        let sent = self
            .logs
            .send(id, |reply| Command::Create { creation, reply });
        async move {
            match sent {
                Ok(answer) => answer.await.unwrap_or(Err(CreateError::Stopped)),
                Err(Unsent::Disabled) => Err(CreateError::Disabled),
                Err(Unsent::Unplaced(reason)) => Err(CreateError::Failed(reason)),
                Err(Unsent::Busy) => Err(CreateError::Busy),
                Err(Unsent::Stopped) => Err(CreateError::Stopped),
            }
        }
    }

    /// Delete this broker's copy of a log: its routes go first, open
    /// requests end, the store is removed. The ID stays recorded as deleted
    /// and is never created here again. Deleting a deleted log answers `Ok`.
    ///
    /// # Errors
    ///
    /// See [`DeleteError`]. After `Busy` the same call may be repeated.
    pub fn delete_log(
        &self,
        id: GroupId,
    ) -> impl Future<Output = Result<(), DeleteError>> + Send + 'static + use<> {
        let sent = self.logs.send(id, |reply| Command::Delete { id, reply });
        async move {
            match sent {
                Ok(answer) => answer.await.unwrap_or(Err(DeleteError::Stopped)),
                Err(Unsent::Disabled) => Err(DeleteError::Unknown),
                Err(Unsent::Unplaced(reason)) => Err(DeleteError::Failed(reason)),
                Err(Unsent::Busy) => Err(DeleteError::Busy),
                Err(Unsent::Stopped) => Err(DeleteError::Stopped),
            }
        }
    }

    /// Create this broker's copy of a topic: every partition, on the shard
    /// its ID places it. The caller gives every broker the same spec; a
    /// three-broker topic elects once two brokers hold it. Clients find the
    /// topic on this broker once the call answers `Ok`. A topic that is
    /// ready with the same spec answers `Ok` again, and a call that failed
    /// part way may be repeated. Dropping the future does not cancel
    /// creations that were queued.
    ///
    /// # Errors
    ///
    /// See [`CreateError`]. After `Busy` the same call may be repeated.
    pub fn create_topic(
        &self,
        spec: &TopicSpec,
    ) -> impl Future<Output = Result<(), CreateError>> + Send + 'static + use<> {
        let admitted = self.logs.admit_topic(spec);
        async move {
            let mut answers = Vec::new();
            for (lane, creation) in admitted? {
                let (reply, answer) = oneshot::channel();
                let creation = Box::new(creation);
                let sent = lane.send(Command::Create { creation, reply }).await;
                sent.map_err(|_| CreateError::Stopped)?;
                answers.push(answer);
            }
            let mut created = Ok(());
            for answer in answers {
                let answered = answer.await.unwrap_or(Err(CreateError::Stopped));
                created = created.and(answered);
            }
            created
        }
    }

    /// Delete this broker's copy of a topic: clients lose its partitions
    /// first, open requests end, the stores are removed. Its IDs stay
    /// recorded as deleted and are never created here again; its name is
    /// free. Deleting a deleted topic answers `Ok`.
    ///
    /// # Errors
    ///
    /// See [`DeleteError`]. After `Busy` the same call may be repeated.
    pub fn delete_topic(
        &self,
        id: TopicId,
    ) -> impl Future<Output = Result<(), DeleteError>> + Send + 'static + use<> {
        let lanes = self.logs.topic_lanes(id);
        let table = self.logs.table.clone();
        async move {
            let mut answers = Vec::new();
            for (lane, id) in lanes? {
                let (reply, answer) = oneshot::channel();
                let sent = lane.send(Command::Delete { id, reply }).await;
                sent.map_err(|_| DeleteError::Stopped)?;
                answers.push((id, answer));
            }
            let mut deleted = Ok(());
            for (id, answer) in answers {
                match answer.await.unwrap_or(Err(DeleteError::Stopped)) {
                    // A partition that was reserved and never created.
                    Err(DeleteError::Unknown) => table.forget(id),
                    answered => deleted = deleted.and(answered),
                }
            }
            deleted
        }
    }

    /// Every runtime topic this broker records, deleted ones included, by
    /// ID.
    pub fn topics(&self) -> Vec<TopicStatus> {
        self.logs.table.topics()
    }

    /// Every runtime log this broker records, deleted ones included, by ID.
    /// Topic partitions are not listed.
    pub fn logs(&self) -> Vec<(GroupId, LogState)> {
        self.logs.table.states()
    }

    /// The handle of a ready runtime log or runtime topic partition. Its
    /// status tells whether this broker leads it.
    pub fn runtime_log(&self, id: GroupId) -> Option<ozzy_runtime::log::Log> {
        self.logs.table.log(id)
    }
}
