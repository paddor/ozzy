//! The broker handle's side of runtime logs and runtime topics.

use super::Broker;
use crate::StartupError;
use crate::catalog::PrincipalError;
use crate::logs::{
    ChangeError, Command, CreateError, Creation, DeleteError, HeldTopic, LogSetup, LogSpec,
    LogState, LogTable, TopicRef, TopicSpec, TopicStatus,
};
use ozzy_config::RetentionChange;
use ozzy_proto::{
    GroupId, TopicId,
    access::{Principal, internal_topic},
    admin::PrincipalRow,
};
use std::{collections::BTreeMap, future::Future, sync::Arc};
use tokio::sync::{mpsc, oneshot};

/// What the broker handle and the catalog owner keep to reach the shards'
/// runtime logs.
#[derive(Debug)]
pub(crate) struct LogHandles {
    pub(super) setup: Option<Arc<LogSetup>>,
    pub(super) lanes: BTreeMap<u32, mpsc::Sender<Command>>,
    pub(super) table: LogTable,
}

/// The broker handle's runtime logs and topics: its way to the shards and
/// to the catalog owner. The admin owner holds a copy.
#[derive(Debug, Clone)]
pub(crate) struct Runtime {
    handles: Arc<LogHandles>,
    /// Absent without runtime topics.
    catalog: Option<crate::catalog::Handle>,
}

impl Runtime {
    /// The broker handle's side, and the catalog owner to run when the
    /// deployment has runtime topics. The admin owner gets a copy to serve
    /// the topics.
    pub(super) fn new(
        checked: &crate::CheckedConfig,
        config: &super::config::Config,
        journals: &crate::journals::JournalPlan,
        admin: Option<&mut crate::admin::Admin>,
    ) -> Result<(Self, Option<crate::catalog::Owner>), crate::StartupError> {
        let handles = Arc::new(config.log_handles(journals.logs.clone()));
        let clock = config.clocks.time.sdk_clock();
        let owner = crate::catalog::Owner::new(
            checked,
            handles.clone(),
            &config.omq,
            clock,
            &config.clients,
        )?;
        let (owner, catalog) = owner.unzip();
        let runtime = Self { handles, catalog };
        if let Some(admin) = admin {
            admin.serve_catalog(checked, runtime.clone())?;
        }
        Ok((runtime, owner))
    }
}

impl Runtime {
    /// See [`Broker::create_topic`].
    pub(crate) fn create_topic(
        &self,
        spec: &TopicSpec,
    ) -> impl Future<Output = Result<(), CreateError>> + Send + 'static + use<> {
        let asked = match &self.catalog {
            // A catalog that holds principals alone has no room for topics.
            Some(catalog) if self.class().is_some_and(|class| class.max_topics > 0) => {
                catalog.create(spec)
            }
            _ => Err(CreateError::Disabled),
        };
        async move { asked?.await.unwrap_or(Err(CreateError::Stopped)) }
    }

    /// See [`Broker::delete_topic`]. Tells whether the topic was live until
    /// then.
    pub(crate) fn delete_topic(
        &self,
        id: TopicId,
    ) -> impl Future<Output = Result<bool, DeleteError>> + Send + 'static + use<> {
        let asked = match &self.catalog {
            Some(catalog) => catalog.delete(id),
            None => Err(DeleteError::Unknown),
        };
        async move { asked?.await.unwrap_or(Err(DeleteError::Stopped)) }
    }

    /// See [`Broker::set_retention`].
    pub(crate) fn set_retention(
        &self,
        id: TopicId,
        retention: RetentionChange,
    ) -> impl Future<Output = Result<(), ChangeError>> + Send + 'static + use<> {
        let asked = match &self.catalog {
            Some(catalog) => catalog.set_retention(id, retention),
            None => Err(ChangeError::Unknown),
        };
        async move { asked?.await.unwrap_or(Err(ChangeError::Stopped)) }
    }

    /// See [`Broker::add_partitions`].
    pub(crate) fn add_partitions(
        &self,
        id: TopicId,
        partitions: u32,
    ) -> impl Future<Output = Result<(), ChangeError>> + Send + 'static + use<> {
        let asked = match &self.catalog {
            Some(catalog) => catalog.add_partitions(id, partitions),
            None => Err(ChangeError::Unknown),
        };
        async move { asked?.await.unwrap_or(Err(ChangeError::Stopped)) }
    }

    /// Every principal of the deployment.
    pub(crate) fn principals(
        &self,
    ) -> impl Future<Output = Result<Vec<PrincipalRow>, PrincipalError>> + Send + 'static + use<>
    {
        let asked = match &self.catalog {
            Some(catalog) => catalog.principals(),
            None => Err(PrincipalError::Disabled),
        };
        async move { asked?.await.unwrap_or(Err(PrincipalError::Stopped)) }
    }

    /// Set `principal` on every broker, in place of version `replaces`.
    pub(crate) fn set_principal(
        &self,
        principal: Principal,
        replaces: Option<u64>,
    ) -> impl Future<Output = Result<(), PrincipalError>> + Send + 'static + use<> {
        let asked = match &self.catalog {
            Some(catalog) => catalog.set_principal(principal, replaces),
            None => Err(PrincipalError::Disabled),
        };
        async move { asked?.await.unwrap_or(Err(PrincipalError::Stopped)) }
    }

    /// Remove version `replaces` of the principal called `name` on every
    /// broker.
    pub(crate) fn remove_principal(
        &self,
        name: String,
        replaces: u64,
    ) -> impl Future<Output = Result<(), PrincipalError>> + Send + 'static + use<> {
        let asked = match &self.catalog {
            Some(catalog) => catalog.remove_principal(name, replaces),
            None => Err(PrincipalError::Disabled),
        };
        async move { asked?.await.unwrap_or(Err(PrincipalError::Stopped)) }
    }

    /// Remove every principal on every broker.
    pub(crate) fn reset_principals(
        &self,
    ) -> impl Future<Output = Result<(), PrincipalError>> + Send + 'static + use<> {
        let asked = match &self.catalog {
            Some(catalog) => catalog.reset_principals(),
            None => Err(PrincipalError::Disabled),
        };
        async move { asked?.await.unwrap_or(Err(PrincipalError::Stopped)) }
    }

    /// See [`Broker::catalog_applied`].
    pub(crate) fn catalog_applied(&self) -> u64 {
        let applied = crate::catalog::Handle::applied;
        self.catalog.as_ref().map_or(0, applied)
    }

    /// Whether this broker carried out every catalog entry that its own
    /// copy of the catalog holds, and that copy votes.
    ///
    /// The end a reader sees would not do: the leader it reads from may have
    /// lost the lead without knowing, and lack entries.
    pub(super) async fn caught_up(&self) -> Result<bool, StartupError> {
        let Some(catalog) = &self.catalog else {
            return Ok(true);
        };
        match self.handles.catalog_end().await {
            Some(end) => catalog.held(end).await,
            None => Ok(false),
        }
    }

    /// How often the runtime logs and topic partitions of this broker
    /// changed.
    pub(crate) fn revision(&self) -> u64 {
        self.handles.table.revision()
    }

    /// The class of topics created at run time, when there is a catalog.
    pub(crate) fn class(&self) -> Option<ozzy_config::TopicClass> {
        self.handles.setup.as_ref()?.topics
    }

    /// Every topic this broker records with what it holds of it, the
    /// catalog topic among them.
    pub(crate) fn topic_rows(&self) -> Vec<(TopicRef, LogState)> {
        self.handles.table.topic_rows()
    }

    /// The shard of this broker that owns log or partition `id`.
    pub(crate) fn shard(&self, id: GroupId) -> Option<u32> {
        self.handles.setup.as_ref()?.shard(id).ok()
    }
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

    /// Check `held`, reserve its partitions, and name each with the lane of its
    /// shard: first those that do not serve yet, then the others.
    fn admit_topic(&self, held: &HeldTopic) -> Result<[Vec<(Lane, Creation)>; 2], CreateError> {
        self.check_topic(held)?;
        let setup = self.setup.as_ref().ok_or(CreateError::Disabled)?;
        let class = setup.topics.ok_or(CreateError::Disabled)?;
        let members = setup.brokers();
        let topic = TopicRef::of(&held.topic);
        let partitions = (0..held.topic.partitions)
            .map(|number| {
                let creation = held.creation(number, &members);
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
        let ready = self.table.admit_topic(&class, &topic, &groups)?;
        let (ready, missing) = partitions
            .into_iter()
            .partition(|(_, creation)| ready.contains(&creation.id));
        Ok([missing, ready])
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

    /// Whether this broker would take `held` as a new topic, whatever it
    /// holds now.
    pub(crate) fn check_topic(&self, held: &HeldTopic) -> Result<(), CreateError> {
        let setup = self.setup.as_ref().ok_or(CreateError::Disabled)?;
        let class = setup.topics.ok_or(CreateError::Disabled)?;
        let topic = &held.topic;
        if topic.partitions == 0 {
            return Err(CreateError::Invalid(
                "a topic has at least one partition".into(),
            ));
        }
        // The catalog topic takes no room of the class.
        if topic.partitions as usize > class.max_partitions && !internal_topic(&topic.name) {
            return Err(CreateError::Full);
        }
        // One partition stands for all: they differ in number and IDs.
        let first = held.creation(0, &setup.brokers());
        setup.record(&first, uuid::Uuid::nil()).map(drop)
    }

    /// Whether the deployment is a single broker.
    pub(crate) fn single(&self) -> bool {
        let setup = self.setup.as_ref();
        setup.is_some_and(|setup| setup.brokers().len() == 1)
    }

    /// The runtime topics this broker holds a copy or part of, by ID. The
    /// catalog topic is not among them.
    pub(crate) fn held_topics(&self) -> Vec<uuid::Uuid> {
        let rows = self.table.topic_rows().into_iter();
        let rows = rows.filter(|(topic, _)| !topic.internal());
        rows.map(|(topic, _)| topic.id).collect()
    }

    /// How many partitions of the runtime topic `id` this broker serves: all it
    /// had when it last served them all.
    pub(crate) fn serves(&self, id: uuid::Uuid) -> u32 {
        let rows = self.table.topic_rows().into_iter();
        let served =
            |(topic, state): &(TopicRef, LogState)| topic.id == id && *state == LogState::Ready;
        rows.filter(served).map(|(topic, _)| topic.partitions).sum()
    }

    /// The catalog topic and the class its topics share, when the
    /// deployment has runtime topics.
    pub(crate) fn catalog(&self) -> Option<(HeldTopic, ozzy_config::TopicClass)> {
        let setup = self.setup.as_ref()?;
        Some((setup.catalog(), setup.topics?))
    }

    /// Where the catalog ends, once this broker's own copy of it votes.
    async fn catalog_end(&self) -> Option<u64> {
        let (catalog, _) = self.catalog()?;
        let members = self.setup.as_ref()?.brokers();
        let id = catalog.creation(0, &members).id;
        let answer = self.send(id, |reply| Command::End { id, reply }).ok()?;
        answer.await.ok().flatten()
    }

    /// Create this broker's copy of a topic: every partition, on the shard
    /// its ID places it. Clients find the topic on this broker once the
    /// call answers `Ok`. A topic that is ready answers `Ok` again, once it
    /// is as `held` has it, if that is newer. The partitions it has learn of
    /// others once those serve: until then, it is the topic it was, also after
    /// a restart. A call that failed part way may be repeated. Dropping the
    /// future does not cancel what was queued.
    pub(crate) fn hold_topic(
        &self,
        held: &HeldTopic,
    ) -> impl Future<Output = Result<(), CreateError>> + Send + 'static + use<> {
        let admitted = self.admit_topic(held);
        async move {
            for partitions in admitted? {
                let mut answers = Vec::new();
                for (lane, creation) in partitions {
                    let (reply, answer) = oneshot::channel();
                    let creation = Box::new(creation);
                    let sent = lane.send(Command::Create { creation, reply }).await;
                    sent.map_err(|_| CreateError::Stopped)?;
                    answers.push(answer);
                }
                let mut held = Ok(());
                for answer in answers {
                    held = held.and(answer.await.unwrap_or(Err(CreateError::Stopped)));
                }
                held?;
            }
            Ok(())
        }
    }

    /// Delete this broker's copy of a topic: clients lose its partitions
    /// first, open requests end, the stores are removed. Its IDs stay
    /// recorded as deleted and are never created here again; its name is
    /// free. Deleting a deleted topic answers `Ok`.
    pub(crate) fn delete_topic(
        &self,
        id: TopicId,
    ) -> impl Future<Output = Result<(), DeleteError>> + Send + 'static + use<> {
        let lanes = self.topic_lanes(id);
        let table = self.table.clone();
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
                    // A failed one is tried again. A busy one may be what is
                    // left of a failed creation, which says nothing of others.
                    Err(DeleteError::Failed(error)) => {
                        deleted = Err(DeleteError::Failed(error));
                    }
                    answered => deleted = deleted.and(answered),
                }
            }
            deleted
        }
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
        let handles = &self.logs.handles;
        let sent = handles.send(id, |reply| Command::Create { creation, reply });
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
    /// A topic partition is no log: it answers `Unknown`.
    ///
    /// # Errors
    ///
    /// See [`DeleteError`]. After `Busy` the same call may be repeated.
    pub fn delete_log(
        &self,
        id: GroupId,
    ) -> impl Future<Output = Result<(), DeleteError>> + Send + 'static + use<> {
        let handles = &self.logs.handles;
        // A topic partition goes with its topic only.
        let sent = if handles.table.of_topic(id) {
            Err(Unsent::Disabled)
        } else {
            handles.send(id, |reply| Command::Delete { id, reply })
        };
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

    /// Create a topic on every broker of the deployment. The catalog topic
    /// orders the request among all others; each broker then creates its
    /// copy of every partition. The call answers once this broker has done
    /// so and clients find the topic here. The other brokers follow, and a
    /// three-broker topic serves once two brokers hold it.
    ///
    /// A topic that exists with the same spec answers `Ok` again, so a call
    /// whose answer was lost may be repeated. Dropping the future does not
    /// take the request back. A call the catalog cannot take, for want of
    /// a quorum, answers `Failed` after 30 seconds; its request may still
    /// take effect.
    ///
    /// # Errors
    ///
    /// See [`CreateError`]. After `Busy` the same call may be repeated.
    pub fn create_topic(
        &self,
        spec: &TopicSpec,
    ) -> impl Future<Output = Result<(), CreateError>> + Send + 'static + use<> {
        self.logs.create_topic(spec)
    }

    /// Delete a topic on every broker of the deployment, ordered by the
    /// catalog topic as creation is. On each broker clients lose its
    /// partitions first, open requests end, and the stores are removed.
    /// The call answers once this broker has done so, or as a creation
    /// does when the catalog cannot take it. The topic's IDs are never
    /// used again; its name is free. Deleting a deleted topic answers
    /// `Ok`. Only topics created at run time can be deleted.
    ///
    /// # Errors
    ///
    /// See [`DeleteError`]. After `Busy` the same call may be repeated.
    pub fn delete_topic(
        &self,
        id: TopicId,
    ) -> impl Future<Output = Result<(), DeleteError>> + Send + 'static + use<> {
        let deleted = self.logs.delete_topic(id);
        async move { deleted.await.map(drop) }
    }

    /// Give a topic other retention targets on every broker of the
    /// deployment. The catalog topic orders the change as it does a creation,
    /// and a target that `retention` leaves out stays as the changes before
    /// this one made it. The call answers once this broker recorded it; each
    /// partition's leader then has its copies confirm the new policy, and
    /// expired segments go within seconds. Lower targets remove records for
    /// good. Only topics created at run time can change: the configuration sets
    /// the targets of its own.
    ///
    /// # Errors
    ///
    /// See [`ChangeError`]. After `Busy` the same call may be repeated.
    pub fn set_retention(
        &self,
        id: TopicId,
        retention: RetentionChange,
    ) -> impl Future<Output = Result<(), ChangeError>> + Send + 'static + use<> {
        self.logs.set_retention(id, retention)
    }

    /// Give a topic more partitions: `partitions` of them from then on, on
    /// every broker of the deployment. The catalog topic orders the change as
    /// it does a creation. The call answers once this broker holds the new
    /// partitions; a topic that has this many already answers `Ok` too. No
    /// partition ever goes, and only topics created at run time can grow.
    ///
    /// Records keep their partitions. Keys go to other partitions from then
    /// on, so records of one key before and after the change are in no order
    /// to each other, and deduplication does not match them. Running clients
    /// notice the new count within seconds. Consumer groups that existed
    /// before read the new partitions from their first record.
    ///
    /// # Errors
    ///
    /// See [`ChangeError`]. After `Busy` the same call may be repeated.
    pub fn add_partitions(
        &self,
        id: TopicId,
        partitions: u32,
    ) -> impl Future<Output = Result<(), ChangeError>> + Send + 'static + use<> {
        self.logs.add_partitions(id, partitions)
    }

    /// Catalog entries this broker has applied since it started, from the
    /// first one. Brokers that applied the same number decided every
    /// creation and deletion alike. What the last ones decided may still be
    /// on its way to the disk. Zero without runtime topics.
    pub fn catalog_applied(&self) -> u64 {
        self.logs.catalog_applied()
    }

    /// Every runtime topic this broker holds a copy or part of, by ID. A
    /// deleted topic is gone once this broker removed its copy. The catalog
    /// topic is not listed.
    pub fn topics(&self) -> Vec<TopicStatus> {
        self.logs.handles.table.topics()
    }

    /// Every runtime log this broker records, deleted ones included, by ID.
    /// Topic partitions are not listed.
    pub fn logs(&self) -> Vec<(GroupId, LogState)> {
        self.logs.handles.table.states()
    }

    /// The handle of a ready runtime log or runtime topic partition. Its
    /// status tells whether this broker leads it.
    pub fn runtime_log(&self, id: GroupId) -> Option<ozzy_runtime::log::Log> {
        self.logs.handles.table.log(id)
    }
}
