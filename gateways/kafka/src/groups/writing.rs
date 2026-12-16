//! The gateway's writer of the groups topic and its records in flight.
//!
//! Records wait in a queue and go to the writer one at a time, oldest
//! first. The admission of the oldest is a future kept across the owner's
//! turns, so a record that waits for room in the writer holds up only the
//! records behind it, never the owner's timers, loads, or confirmations.
//! The writer batches what it admits back to back.

use super::{Keeping, topic};
use crate::coordinator::Outgoing;
use futures::{StreamExt, stream::FuturesUnordered};
use ozzy::{BrokerLinks, MessageId, RecordInput, RetryPolicy, SharedTopicWriter};
use ozzy::{SharedTopicPendingRecord, SharedTopicWriterConfig};
use std::collections::VecDeque;
use std::task::{Context, Poll};
use std::{pin::Pin, time::Duration};
use tokio::time::Instant;

/// Records admitted in one poll before the owner gets its turn back.
const ADMITS: usize = 64;

/// A record's outcome.
#[derive(Debug, Clone, Copy)]
pub(super) struct Written {
    /// The partition it is for.
    pub number: u32,
    /// The load of the coordinator that made it.
    pub load: u64,
    /// Its ID, as the coordinator gave it.
    pub id: u64,
    /// Whether it was confirmed.
    pub confirmed: bool,
}

/// A record not sent yet, for partition `number` and the coordinator of
/// `load`. Past `due` it is answered as not confirmed, unsent.
struct Queued {
    number: u32,
    load: u64,
    outgoing: Outgoing,
    due: Instant,
}

/// What a finished admission hands back: the writer, if it still works,
/// and the record's confirmation, if the writer took it.
struct Admitted {
    writer: Option<SharedTopicWriter>,
    number: u32,
    load: u64,
    id: u64,
    pending: Option<SharedTopicPendingRecord>,
}

/// How to open a writer of the groups topic.
#[derive(Clone)]
struct Opener {
    links: BrokerLinks,
    config: SharedTopicWriterConfig,
    retry: RetryPolicy,
}

type Admission = Pin<Box<dyn Future<Output = Admitted>>>;
type Confirmation = Pin<Box<dyn Future<Output = Written>>>;

/// Sends the coordinators' records and waits for their confirmations.
pub(super) struct Writing {
    opener: Opener,
    /// How long a record may wait to be sent, queue time included, and
    /// then to be confirmed.
    wait: Duration,
    /// Opened at the first record, and again after it fails. The running
    /// admission holds it.
    writer: Option<SharedTopicWriter>,
    /// Records not sent yet, oldest first.
    queue: VecDeque<Queued>,
    /// The admission of the oldest record, kept across turns.
    admitting: Option<Admission>,
    pending: FuturesUnordered<Confirmation>,
}

impl Writing {
    /// A writer of the groups topic through `links`, opened when needed.
    pub(super) fn new(links: BrokerLinks, keeping: &Keeping) -> Self {
        let opener = Opener {
            links,
            config: keeping.writer.clone(),
            retry: keeping.retry,
        };
        Self {
            opener,
            wait: keeping.store_wait,
            writer: None,
            queue: VecDeque::new(),
            admitting: None,
            pending: FuturesUnordered::new(),
        }
    }

    /// Queue `outgoing` for partition `number` and the coordinator of
    /// `load`. A record not sent within the store wait, or not confirmed
    /// within another, is answered as not confirmed, so the requests
    /// waiting on it end.
    pub(super) fn queue(&mut self, number: u32, load: u64, outgoing: Outgoing) {
        let due = Instant::now() + self.wait;
        let queued = Queued {
            number,
            load,
            outgoing,
            due,
        };
        self.queue.push_back(queued);
    }

    /// Drop the queued records of coordinators that `current` no longer
    /// names: their requests ended with the coordinator.
    pub(super) fn retain(&mut self, current: impl Fn(u32, u64) -> bool) {
        self.queue
            .retain(|queued| current(queued.number, queued.load));
    }

    /// The next outcome, or `None` while nothing is queued or in flight.
    /// Dropping the future loses nothing: the admission and the
    /// confirmations wait in `self`.
    pub(super) async fn next(&mut self) -> Option<Written> {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Written>> {
        for admitted in 0.. {
            if admitted == ADMITS {
                cx.waker().wake_by_ref();
                break;
            }
            if self.admitting.is_none() {
                let Some(queued) = self.queue.pop_front() else {
                    break;
                };
                if queued.due <= Instant::now() {
                    eprintln!("ozzy-kafka: topic {}: store not sent in time", topic::NAME);
                    return Poll::Ready(Some(Written {
                        number: queued.number,
                        load: queued.load,
                        id: queued.outgoing.id,
                        confirmed: false,
                    }));
                }
                self.admitting = Some(self.admit(queued));
            }
            let Some(admitting) = self.admitting.as_mut() else {
                break;
            };
            let Poll::Ready(admitted) = admitting.as_mut().poll(cx) else {
                break;
            };
            self.admitting = None;
            self.confirm(admitted);
        }
        match self.pending.poll_next_unpin(cx) {
            Poll::Ready(Some(written)) => Poll::Ready(Some(written)),
            Poll::Ready(None) if self.admitting.is_none() && self.queue.is_empty() => {
                Poll::Ready(None)
            }
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        }
    }

    /// The admission of `queued`, with the writer, opening one if there is
    /// none, until the record's `due`.
    fn admit(&mut self, queued: Queued) -> Admission {
        let writer = self.writer.take().ok_or_else(|| self.opener.clone());
        Box::pin(async move {
            let Queued {
                number,
                load,
                outgoing,
                due,
            } = queued;
            let id = outgoing.id;
            let writer = match writer {
                Ok(writer) => Some(writer),
                Err(opener) => opener.open(due).await,
            };
            let (writer, pending) = match writer {
                Some(writer) => send(writer, number, outgoing, due).await,
                None => (None, None),
            };
            Admitted {
                writer,
                number,
                load,
                id,
                pending,
            }
        })
    }

    /// Take the writer back from `admitted` and wait for its record's
    /// confirmation, at most the store wait.
    fn confirm(&mut self, admitted: Admitted) {
        let Admitted {
            writer,
            number,
            load,
            id,
            pending,
        } = admitted;
        self.writer = writer;
        let wait = self.wait;
        self.pending.push(Box::pin(async move {
            let confirmed = match pending {
                Some(pending) => {
                    let confirmed = tokio::time::timeout(wait, pending.confirmed()).await;
                    matches!(confirmed, Ok(Ok(_)))
                }
                None => false,
            };
            Written {
                number,
                load,
                id,
                confirmed,
            }
        }));
    }
}

impl Opener {
    /// A writer of the groups topic, or `None` if none opens by `due`.
    async fn open(self, due: Instant) -> Option<SharedTopicWriter> {
        let opening = SharedTopicWriter::open(&self.links, topic::NAME, self.config, self.retry);
        match tokio::time::timeout_at(due, opening).await {
            Ok(Ok(opened)) => Some(opened),
            Ok(Err(failure)) => {
                eprintln!("ozzy-kafka: topic {}: no writer: {failure}", topic::NAME);
                None
            }
            Err(_) => {
                eprintln!("ozzy-kafka: topic {}: no writer in time", topic::NAME);
                None
            }
        }
    }
}

/// Send `outgoing` to partition `number` by `due`. The writer comes back
/// unless it failed; a send cut off at `due` admitted nothing.
async fn send(
    mut writer: SharedTopicWriter,
    number: u32,
    outgoing: Outgoing,
    due: Instant,
) -> (Option<SharedTopicWriter>, Option<SharedTopicPendingRecord>) {
    let input = RecordInput::multipart(MessageId::new(), outgoing.parts);
    let sent = tokio::time::timeout_at(due, writer.send_to_partition(input, number)).await;
    match sent {
        Ok(Ok(pending)) => (Some(writer), Some(pending)),
        Ok(Err(failure)) => {
            eprintln!("ozzy-kafka: topic {}: store failed: {failure}", topic::NAME);
            (None, None)
        }
        Err(_) => {
            eprintln!("ozzy-kafka: topic {}: store not sent in time", topic::NAME);
            (Some(writer), None)
        }
    }
}

impl std::fmt::Debug for Writing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Writing")
            .field("open", &self.writer.is_some())
            .field("queued", &self.queue.len())
            .field("admitting", &self.admitting.is_some())
            .field("pending", &self.pending.len())
            .finish_non_exhaustive()
    }
}
