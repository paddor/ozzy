//! This broker's copies of the topics the catalog holds. A keeper makes and
//! removes them in the order the entries decided it, beside the catalog
//! owner: a device that hangs holds up its topics and no other entry.

use crate::logs::{CreateError, DeleteError, HeldTopic};
use crate::serving::LogHandles;
use ozzy_proto::{MessageId, TopicId};
use ozzy_runtime::profiling;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

/// Wait before the broker tries again what it was too busy for.
const RETRY: Duration = Duration::from_millis(50);
/// Decided and not carried out, before the owner decides no further entry.
const DECIDED: usize = 1024;

/// What an applied entry has this broker do.
#[derive(Debug)]
pub(super) enum Work {
    /// Hold these topics and no others.
    Match(Vec<HeldTopic>),
    /// Hold a copy of a topic, as this entry made or changed it.
    Hold(MessageId, HeldTopic),
    /// Remove the copy of a topic, as this entry says.
    Remove(MessageId, Uuid),
    /// Tell whether everything before this was carried out.
    Report(oneshot::Sender<bool>),
}

/// The entry that was carried out, with the result.
#[derive(Debug)]
pub(super) enum Done {
    Held(MessageId, Result<(), CreateError>),
    Removed(MessageId, Result<(), DeleteError>),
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
    work: mpsc::Receiver<Work>,
    done: mpsc::Sender<Done>,
    /// Topics the catalog holds and this broker could not create, each
    /// with the reason. A failed creation stays as it is until a restart
    /// discards it, and the catalog is applied again.
    unheld: BTreeMap<Uuid, String>,
}

impl Keeper {
    /// A keeper of the copies behind `handles`, and the owner's end of it.
    pub(super) fn new(handles: Arc<LogHandles>) -> (Self, Copies) {
        let (work, orders) = mpsc::channel(DECIDED);
        let (reports, done) = mpsc::channel(DECIDED);
        let keeper = Self {
            handles,
            work: orders,
            done: reports,
            unheld: BTreeMap::new(),
        };
        (keeper, Copies { work, done })
    }

    /// Carry out what the owner decides until it is gone.
    pub(super) async fn run(mut self) {
        while let Some(work) = self.work.recv().await {
            let done = match work {
                Work::Match(topics) => {
                    self.match_topics(&topics).await;
                    continue;
                }
                Work::Report(reply) => {
                    let _ = reply.send(self.unheld.is_empty());
                    continue;
                }
                Work::Hold(entry, topic) => Done::Held(entry, self.keep(&topic).await),
                Work::Remove(entry, id) => Done::Removed(entry, self.remove(id).await),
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
        let kept = hold(&self.handles, held).await;
        if let Err(error) = &kept {
            let name = &held.topic.name;
            let reason = format!("this broker cannot hold topic {name}: {error}");
            let message = format!("catalog: {reason}; a restart tries again");
            profiling::log(profiling::Level::Error, &message);
            self.unheld.insert(id, reason);
        }
        kept
    }

    /// Remove this broker's copy of the deleted topic `id`.
    async fn remove(&mut self, id: Uuid) -> Result<(), DeleteError> {
        let unfinished = self.unheld.remove(&id).is_some();
        let topic = TopicId::from_bytes(*id.as_bytes());
        loop {
            match self.handles.delete_topic(topic).await {
                // What this broker could not create stays busy until a
                // restart discards it; the rest of the copy is gone.
                Err(DeleteError::Busy) if unfinished => return Ok(()),
                Err(DeleteError::Busy) => tokio::time::sleep(RETRY).await,
                // Unknown: nothing of it was created here.
                Ok(()) | Err(DeleteError::Unknown) => return Ok(()),
                Err(error) => {
                    let message = format!("catalog: this broker cannot delete topic {id}: {error}");
                    profiling::log(profiling::Level::Error, &message);
                    return Err(error);
                }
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
