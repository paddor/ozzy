//! This broker's copies of the topics the catalog holds. A keeper makes and
//! removes them in the order the entries decided it, beside the catalog
//! owner: a device that hangs holds up its topics and no other entry.

use crate::logs::{CreateError, DeleteError, HeldTopic};
use crate::serving::LogHandles;
use ozzy_proto::{MessageId, TopicId};
use ozzy_runtime::{profiling, replicated::SdkClock};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

/// Wait before the broker tries again what it was too busy for.
const RETRY: Duration = Duration::from_millis(50);
/// How often it asks a busy shard to remove a partition, before the other
/// topics have their turn.
const BUSY: usize = 100;
/// Wait before the broker tries again what failed.
const AGAIN: Duration = Duration::from_secs(5);
/// Decided and not carried out, before the owner decides no further entry.
const DECIDED: usize = 1024;

/// What an applied entry has this broker do.
#[derive(Debug)]
pub(super) enum Work {
    /// Hold these topics and no others.
    Match(Vec<HeldTopic>),
    /// Hold a copy of a topic, as this entry made or changed it.
    Hold(MessageId, HeldTopic),
    /// Remove the copy of a topic, as this entry says, and tell whether the
    /// topic was live before it.
    Remove(MessageId, Uuid, bool),
    /// Tell whether this broker holds every topic it was told to before this.
    Report(oneshot::Sender<bool>),
}

/// The entry that was carried out, with the result.
#[derive(Debug)]
pub(super) enum Done {
    Held(MessageId, Result<(), CreateError>),
    /// Whether the topic was live before.
    Removed(MessageId, Result<bool, DeleteError>),
}

/// The owner's end: what to do, and what was done.
#[derive(Debug)]
pub(super) struct Copies {
    pub(super) work: mpsc::Sender<Work>,
    pub(super) done: mpsc::Receiver<Done>,
}

/// Carries [`Work`] out.
#[derive(Debug)]
pub(super) struct Keeper {
    handles: Arc<LogHandles>,
    clock: SdkClock,
    work: mpsc::Receiver<Work>,
    done: mpsc::Sender<Done>,
    /// Topics the catalog holds and this broker could not create, each
    /// with the reason. A failed creation stays as it is until a restart
    /// discards it, and the catalog is applied again.
    unheld: BTreeMap<Uuid, String>,
    /// Deleted topics that were such ones: what is left of them stays busy
    /// until a restart.
    remains: BTreeSet<Uuid>,
    /// Topics of which this broker has a whole copy that it could not change
    /// or remove: the topic as it is to be, or `None` for a deleted one. Also
    /// new ones that need the name or the room of such a deleted one. The
    /// other brokers go by the entry, so this one tries until it can.
    late: BTreeMap<Uuid, Option<HeldTopic>>,
    /// When it tries the next time, on `clock`.
    again: Duration,
}

impl Keeper {
    /// A keeper of the copies behind `handles`, and the owner's end of it.
    pub(super) fn new(handles: Arc<LogHandles>, clock: SdkClock) -> (Self, Copies) {
        let (work, orders) = mpsc::channel(DECIDED);
        let (reports, done) = mpsc::channel(DECIDED);
        let keeper = Self {
            handles,
            clock,
            work: orders,
            done: reports,
            unheld: BTreeMap::new(),
            remains: BTreeSet::new(),
            late: BTreeMap::new(),
            again: Duration::ZERO,
        };
        (keeper, Copies { work, done })
    }

    /// Carry out what the owner decides until it is gone.
    pub(super) async fn run(mut self) {
        loop {
            let work = tokio::select! {
                work = self.work.recv() => work,
                () = self.clock.until(self.again), if !self.late.is_empty() => {
                    self.catch_up().await;
                    continue;
                }
            };
            let done = match work {
                None => return,
                Some(Work::Match(topics)) => {
                    self.match_topics(&topics).await;
                    continue;
                }
                Some(Work::Report(reply)) => {
                    let _ = reply.send(self.holds_all());
                    continue;
                }
                Some(Work::Hold(entry, topic)) => Done::Held(entry, self.keep(&topic).await),
                Some(Work::Remove(entry, id, live)) => {
                    let removed = self.remove(id).await;
                    Done::Removed(entry, removed.map(|()| live))
                }
            };
            if self.done.send(done).await.is_err() {
                return;
            }
        }
    }

    /// Hold `topics` and no others. Copies of deleted topics go first: they
    /// may hold the name and room a live topic needs.
    async fn match_topics(&mut self, topics: &[HeldTopic]) {
        let live = |id: &Uuid| topics.iter().any(|held| held.topic.id == *id);
        for id in self.handles.held_topics() {
            if !live(&id) {
                let _ = self.remove(id).await;
            }
        }
        for topic in topics {
            let _ = self.keep(topic).await;
        }
    }

    /// Hold this broker's copy of the live topic `held`, as it is now. A
    /// copy it cannot make stays missing until a restart.
    async fn keep(&mut self, held: &HeldTopic) -> Result<(), CreateError> {
        let id = held.topic.id;
        if let Some(reason) = self.unheld.get(&id) {
            return Err(CreateError::Failed(reason.clone()));
        }
        self.late.remove(&id);
        let kept = hold(&self.handles, held).await;
        kept.map_err(|error| self.missed(held, error))
    }

    /// Whether this broker has a copy of every topic it was told to hold.
    fn holds_all(&self) -> bool {
        let mut late = self.late.iter();
        self.unheld.is_empty()
            && late.all(|(id, topic)| topic.is_none() || self.handles.serves(*id))
    }

    /// `error` kept this broker from holding `held` as it is now. Decide when
    /// it tries again, and return what to answer.
    fn missed(&mut self, held: &HeldTopic, error: CreateError) -> CreateError {
        let (id, name) = (held.topic.id, &held.topic.name);
        if self.handles.serves(id) {
            let what = format!("topic {name} keeps its old limits here: {error}");
            self.postpone(id, Some(held.clone()), &what);
            return error;
        }
        // Refused before anything was recorded: a deleted topic that is still
        // here has the name or the room.
        let taken = matches!(error, CreateError::Exists | CreateError::Full);
        if taken && self.late.values().any(Option::is_none) {
            let what = format!("topic {name} waits here until a deleted topic is removed");
            self.postpone(id, Some(held.clone()), &what);
            return CreateError::Failed(what);
        }
        let reason = format!("this broker cannot hold topic {name}: {error}");
        let message = format!("catalog: {reason}; a restart tries again");
        profiling::log(profiling::Level::Error, &message);
        self.late.remove(&id);
        self.unheld.insert(id, reason);
        error
    }

    /// Remove this broker's copy of the deleted topic `id`.
    async fn remove(&mut self, id: Uuid) -> Result<(), DeleteError> {
        if self.unheld.remove(&id).is_some() {
            self.remains.insert(id);
        }
        self.late.remove(&id);
        let removed = self.erase(id).await;
        match &removed {
            Err(error) => {
                let what = format!("this broker cannot delete topic {id}: {error}");
                self.postpone(id, None, &what);
            }
            // A topic may wait for its name or room. Whoever deletes by name
            // looks for that one next.
            Ok(()) if self.late.values().any(Option::is_some) => self.catch_up().await,
            Ok(()) => {}
        }
        removed
    }

    /// Try again later what failed for topic `id`, and log `what` the first
    /// time.
    fn postpone(&mut self, id: Uuid, topic: Option<HeldTopic>, what: &str) {
        if self.late.is_empty() {
            self.again = self.clock.now() + AGAIN;
        }
        if self.late.insert(id, topic).is_none() {
            let message = format!("catalog: {what}; it tries again");
            profiling::log(profiling::Level::Error, &message);
        }
    }

    /// Try once more what failed before. Deleted topics go first: they may
    /// hold the name and room another one needs.
    async fn catch_up(&mut self) {
        let mut late = Vec::from_iter(self.late.clone());
        late.sort_by_key(|(_, topic)| topic.is_some());
        for (id, topic) in late {
            let done = match &topic {
                None => self.erase(id).await.is_ok(),
                Some(held) => match hold(&self.handles, held).await {
                    Ok(()) => true,
                    Err(error) => {
                        self.missed(held, error);
                        false
                    }
                },
            };
            if done {
                self.late.remove(&id);
                let message = format!("catalog: this broker made up for topic {id}");
                profiling::log(profiling::Level::Info, &message);
            }
        }
        self.again = self.clock.now() + AGAIN;
    }

    /// Have the shards remove every partition of topic `id`.
    async fn erase(&self, id: Uuid) -> Result<(), DeleteError> {
        let topic = TopicId::from_bytes(*id.as_bytes());
        let mut tries = 1;
        loop {
            match self.handles.delete_topic(topic).await {
                // The rest of the copy is gone.
                Err(DeleteError::Busy) if self.remains.contains(&id) => return Ok(()),
                Err(DeleteError::Busy) if tries < BUSY => {
                    tries += 1;
                    tokio::time::sleep(RETRY).await;
                }
                // Unknown: nothing of it was created here.
                Err(DeleteError::Unknown) => return Ok(()),
                removed => return removed,
            }
        }
    }
}

/// Have this broker hold a copy of `held`, waiting while it is busy.
pub(super) async fn hold(handles: &LogHandles, held: &HeldTopic) -> Result<(), CreateError> {
    loop {
        match handles.hold_topic(held).await {
            Err(CreateError::Busy) => tokio::time::sleep(RETRY).await,
            done => return done,
        }
    }
}
