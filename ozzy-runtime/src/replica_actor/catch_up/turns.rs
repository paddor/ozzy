//! Which copies of a shard take a checkpoint now. Each one stores a second log
//! beside its own and has its primary pin files, so a few go at a time and
//! the others keep still until then.

use futures::{FutureExt, future::BoxFuture};
use std::{
    fmt,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// How many copies of one shard take a checkpoint at the same time.
pub(in crate::replica_actor) const TURNS: usize = 2;

/// The turns that the copies of one shard share.
#[derive(Debug, Clone)]
pub(in crate::replica_actor) struct Turns(Arc<Semaphore>);

impl Default for Turns {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(TURNS)))
    }
}

/// One copy's turn, or its place in the queue for one.
#[derive(Default)]
pub(super) struct Place {
    turns: Turns,
    held: Option<OwnedSemaphorePermit>,
    queued: Option<BoxFuture<'static, Option<OwnedSemaphorePermit>>>,
}

impl fmt::Debug for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Place")
            .field("held", &self.held.is_some())
            .field("queued", &self.queued.is_some())
            .finish_non_exhaustive()
    }
}

impl Place {
    pub(super) fn among(turns: Turns) -> Self {
        Self {
            turns,
            ..Self::default()
        }
    }

    /// Whether it is this copy's turn. If not, it queues for one, and
    /// [`Self::poll_turn`] says when to look again. Its turn `alone` begins
    /// when nobody else has one.
    pub(super) fn take(&mut self, alone: bool) -> bool {
        if self.held.is_none() {
            let turns = &self.turns.0;
            let queued = self.queued.get_or_insert_with(|| {
                let count = if alone { TURNS as u32 } else { 1 };
                let turn = turns.clone().acquire_many_owned(count);
                async { turn.await.ok() }.boxed()
            });
            if let Some(turn) = queued.now_or_never() {
                self.held = turn;
                self.queued = None;
            }
        }
        self.held.is_some()
    }

    /// Ready once a copy in the queue got its turn.
    pub(super) fn poll_turn(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(queued) = &mut self.queued else {
            return Poll::Pending;
        };
        queued.poll_unpin(cx).map(|turn| {
            self.held = turn;
            self.queued = None;
        })
    }

    /// Give the turn, or the place in the queue, to the others.
    pub(super) fn leave(&mut self) {
        self.held = None;
        self.queued = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_get_their_turn_in_the_order_they_asked() {
        let turns = Turns::default();
        let mut places: Vec<_> = (0..TURNS + 3)
            .map(|_| Place::among(turns.clone()))
            .collect();
        let holding = |places: &mut Vec<Place>| {
            let taken: Vec<_> = (places.iter_mut()).map(|place| place.take(false)).collect();
            (taken.iter().enumerate())
                .filter_map(|(copy, taken)| taken.then_some(copy))
                .collect::<Vec<_>>()
        };
        assert_eq!(holding(&mut places), [0, 1]);
        // Asking again is no second turn.
        assert_eq!(holding(&mut places), [0, 1]);
        // The first in the queue gave up, so the next one follows.
        places[2].leave();
        places[1].leave();
        assert!(!places[1].take(false), "others asked before");
        assert_eq!(holding(&mut places), [0, 3]);
        // A copy that is gone leaves its turn.
        places.remove(0);
        assert_eq!(holding(&mut places), [2, 3]);
        // One that has to go alone waits for both, and the others for it.
        places[0].leave();
        places[1].leave();
        assert!(!places[0].take(true) && !places[1].take(false));
        places[2].leave();
        assert!(!places[0].take(true) && !places[1].take(false));
        places[3].leave();
        assert!(places[0].take(true) && !places[1].take(false));
        places[0].leave();
        assert!(places[1].take(false));
    }
}
