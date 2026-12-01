//! The state of one kind of retention job that runs beside writes.

/// Where a retention job stands: captured by a settled turn, in flight for
/// its attempt, or finished and awaiting an owner step between writes.
#[derive(Debug, Default)]
pub(super) enum Job<W, D> {
    #[default]
    Idle,
    /// Captured by a settled turn; the shard starts it as a job.
    Captured(Box<W>),
    /// Detached work in flight for this attempt.
    Running(u64),
    /// Detached work finished; an owner step between writes installs it.
    Done(Box<D>),
}

impl<W, D> Job<W, D> {
    /// Whether a job is captured, running, or done.
    pub(super) const fn busy(&self) -> bool {
        !matches!(self, Self::Idle)
    }

    /// Whether a finished job awaits its owner step.
    pub(super) const fn done(&self) -> bool {
        matches!(self, Self::Done(_))
    }

    /// Whether `attempt` is the one in flight. A stale completion is not.
    pub(super) fn running(&self, attempt: u64) -> bool {
        matches!(self, Self::Running(running) if *running == attempt)
    }

    /// The captured work, now running under the attempt it carries.
    pub(super) fn start(&mut self, attempt: impl FnOnce(&W) -> u64) -> Option<W> {
        match std::mem::take(self) {
            Self::Captured(work) => {
                *self = Self::Running(attempt(&work));
                Some(*work)
            }
            other => {
                *self = other;
                None
            }
        }
    }

    /// The finished result. Leaves the job idle either way.
    pub(super) fn take_done(&mut self) -> Option<Box<D>> {
        match std::mem::take(self) {
            Self::Done(done) => Some(done),
            _ => None,
        }
    }
}
