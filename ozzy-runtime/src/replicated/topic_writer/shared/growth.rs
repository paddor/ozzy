//! Partitions that a topic gets while its writer is open. Records go on to the
//! others until the new ones have their writers.

use super::{Partition, SharedTopicWriter, TopicRoutes, TopicWriterError, WriterError};
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};

/// One time that the topic got more partitions. All handles of a producer share
/// it, as its sequences on a partition have one owner.
#[derive(Default)]
pub(super) struct Step {
    /// The writers are being opened, or a handle closes.
    asked: AtomicBool,
    opened: OnceLock<Opened>,
}

struct Opened {
    /// The topic as it is by then, and the writers of its added partitions.
    outcome: Result<(TopicRoutes, Vec<Partition>), TopicWriterError>,
    /// What comes after these partitions, or the next attempt to open them.
    next: Arc<Step>,
}

impl Opened {
    /// The same for one more handle.
    fn share(&self) -> Result<Self, TopicWriterError> {
        let outcome = match &self.outcome {
            Ok((routes, writers)) => {
                let writers = writers.iter().map(Partition::try_clone);
                Ok((routes.clone(), writers.collect::<Result<_, _>>()?))
            }
            Err(error) => Err(error.duplicate()),
        };
        Ok(Self {
            outcome,
            next: self.next.clone(),
        })
    }
}

impl Step {
    /// Open no more writers.
    pub(super) fn stop(&self) {
        self.asked.store(true, Ordering::Relaxed);
    }

    /// [`SharedTopicWriter::flush`] of the partitions that a handle at this step
    /// does not use yet.
    pub(super) fn flush(
        &self,
    ) -> impl std::future::Future<Output = Result<(), WriterError>> + Send + 'static + use<> {
        let mut waits = Vec::new();
        let mut step = self;
        while let Some(opened) = step.opened.get() {
            let writers = opened.outcome.iter().flat_map(|(_, writers)| writers);
            waits.extend(writers.map(|partition| partition.writer.flush()));
            step = &opened.next;
        }
        async move {
            let flushed = futures::future::join_all(waits).await;
            flushed.into_iter().collect()
        }
    }
}

impl SharedTopicWriter {
    /// Use the partitions the topic has by now, or have their writers opened.
    /// Costs a load while there are none.
    pub(super) fn grow(&mut self) -> Result<(), TopicWriterError> {
        if self.routes.grown()?.is_none() {
            return Ok(());
        }
        self.adopt()?;
        if let Some(routes) = self.routes.grown()?
            && !self.next.asked.swap(true, Ordering::Relaxed)
        {
            let first = self.metadata().partition_count();
            let (opening, step) = (self.opening.clone(), self.next.clone());
            let owner = routes.links().runtime().driver().clone();
            owner.spawn(async move {
                // A producer that resumed may have records there already.
                let writers = opening.attach(&routes, first, false).await;
                let _ = step.opened.set(Opened {
                    outcome: writers.map(|writers| (routes, writers)),
                    next: Arc::default(),
                });
            });
        }
        Ok(())
    }

    /// Use the added partitions that have their writers. If they could not be
    /// opened, each handle fails once, and the next record has it tried again.
    pub(super) fn adopt(&mut self) -> Result<(), TopicWriterError> {
        loop {
            // The last handle takes the writers that the others copied.
            let last = Arc::get_mut(&mut self.next).and_then(|step| step.opened.take());
            let opened = match (last, self.next.opened.get()) {
                (Some(last), _) => last,
                (None, None) => return Ok(()),
                (None, Some(opened)) => match opened.share() {
                    // The one that holds the last place is about to go on.
                    Err(TopicWriterError::Writer(WriterError::ProducerLimit)) => return Ok(()),
                    shared => shared?,
                },
            };
            self.next = opened.next;
            let (routes, writers) = opened.outcome?;
            self.state.extend(writers);
            self.routes = routes;
        }
    }
}
