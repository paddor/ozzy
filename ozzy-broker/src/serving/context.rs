//! Transport context and independently controlled protocol/time observations.

use omq_tokio::Context;
use ozzy_runtime::SecretKey;
use std::future::Future;
use std::pin::Pin;
#[cfg(feature = "simulation")]
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::task::{self, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Shared OMQ transport with ordinary or explicitly simulated broker time.
#[derive(Clone, Debug)]
pub struct ServingContext {
    pub(super) omq: Context,
    pub(super) time: Time,
    /// The record of the stores behind each broker peer, when one is kept.
    pub(super) origins: Option<crate::origins::PeerOrigins>,
    /// Whether the broker replaces one that lost its stores.
    pub(super) replacement: crate::replacement::Replacement,
    /// Whether the broker joins a group expanded from a single broker.
    pub(super) joining: bool,
    /// The broker's secret key, in a deployment with keys.
    pub(super) key: Option<SecretKey>,
    /// Held-record memory bounds replacing the defaults: sealed rows loaded
    /// and active-segment rows.
    #[cfg(feature = "simulation")]
    held: Option<(usize, usize)>,
    /// Peers whose traffic the brokers on this context drop.
    #[cfg(feature = "simulation")]
    pub(super) cut: CutPeers,
    /// Whether a node ID stands for the key it names without any proof.
    #[cfg(feature = "simulation")]
    unproven: bool,
}

impl From<Context> for ServingContext {
    fn from(omq: Context) -> Self {
        Self {
            omq,
            time: Time::default(),
            origins: None,
            replacement: crate::replacement::Replacement::default(),
            joining: false,
            key: None,
            #[cfg(feature = "simulation")]
            held: None,
            #[cfg(feature = "simulation")]
            cut: CutPeers::default(),
            #[cfg(feature = "simulation")]
            unproven: false,
        }
    }
}

impl ServingContext {
    /// Serve in place of a broker that lost its stores: every replicated
    /// log this broker is told to create starts as a nonvoting copy, until
    /// [`crate::Broker::end_replacement`]. A broker started on its own
    /// devices reads this from the marker [`crate::provision_replacement`]
    /// left; one on supplied storage is told here, and its caller selects
    /// the recovery of the configured partitions.
    #[must_use]
    pub fn replacing(mut self) -> Self {
        self.replacement = crate::replacement::Replacement::declared();
        self
    }

    /// Serve as a newcomer of an expansion: a recovering copy whose store
    /// promised no view after the expansion view takes the source's history
    /// on the source's word. A broker started on its own devices reads this
    /// from the marker its provisioning left; one on supplied storage is
    /// told here, and its caller selects the recovery of its partitions.
    #[must_use]
    pub const fn joining(mut self) -> Self {
        self.joining = true;
        self
    }

    /// Serve a deployment with keys. `key` belongs to the public key it names
    /// for this broker.
    #[must_use]
    pub fn with_key(mut self, key: SecretKey) -> Self {
        self.key = Some(key);
        self
    }

    /// Use the existing shared manual clock for protocol deadlines and append
    /// timestamps. Physical I/O execution and completion remain independent.
    #[cfg(feature = "simulation")]
    pub fn simulated(
        omq: Context,
        clock: ozzy_runtime::replicated::SdkClock,
        epoch_millis: u64,
    ) -> Self {
        Self {
            omq,
            time: Time::Manual {
                clock,
                epoch_millis: Arc::new(AtomicU64::new(epoch_millis)),
            },
            origins: None,
            replacement: crate::replacement::Replacement::default(),
            joining: false,
            key: None,
            held: None,
            cut: CutPeers::default(),
            unproven: false,
        }
    }

    /// Serve a deployment with keys, and believe every peer the key its node
    /// ID names. Rights are then as in production; only the proof is missing.
    #[cfg(feature = "simulation")]
    #[must_use]
    pub const fn believing_node_ids(mut self) -> Self {
        self.unproven = true;
        self
    }

    /// Whether a broker without a key may serve a deployment with keys.
    #[cfg_attr(
        not(feature = "simulation"),
        expect(clippy::unused_self, reason = "the simulation alone needs no proof")
    )]
    pub(super) const fn believes(&self) -> bool {
        #[cfg(feature = "simulation")]
        return self.unproven;
        #[cfg(not(feature = "simulation"))]
        return false;
    }

    /// Step the manual wall clock of every broker on this context, as a broken
    /// or repaired host clock would. Monotonic time does not move.
    #[cfg(feature = "simulation")]
    pub fn set_epoch_millis(&self, epoch: u64) {
        if let Time::Manual { epoch_millis, .. } = &self.time {
            epoch_millis.store(epoch, Ordering::Relaxed);
        }
    }

    /// Drop, or with `cut` false resume, all PEER traffic of `peer`, a broker or
    /// a client, and what it publishes as a broker, at every broker on this
    /// context, as a network partition would. Messages already admitted still
    /// run.
    #[cfg(feature = "simulation")]
    pub fn cut_peer(&self, peer: ozzy_proto::NodeId, cut: bool) {
        self.cut.0.rcu(|peers| {
            let mut peers = std::collections::BTreeSet::clone(peers);
            if cut {
                peers.insert(peer);
            } else {
                peers.remove(&peer);
            }
            peers
        });
    }

    /// Keep `window` sealed rows loaded and roll a segment early at `active`
    /// rows in each delay partition, so a simulation passes both bounds
    /// with few records.
    #[cfg(feature = "simulation")]
    #[must_use]
    pub const fn with_held_bounds(mut self, window: usize, active: usize) -> Self {
        self.held = Some((window, active));
        self
    }

    /// Apply the held-record bounds to every delay partition of `journals`.
    #[cfg(feature = "simulation")]
    pub(super) fn bound_held(&self, journals: &mut crate::JournalPlan) {
        let Some((window, active)) = self.held else {
            return;
        };
        for partition in &mut journals.partitions {
            let delay = match &mut partition.config {
                crate::JournalConfig::Local(config) => &mut config.delay,
                crate::JournalConfig::Replicated(config) => &mut config.delay,
            };
            if let Some(delay) = delay {
                delay.window = window;
                delay.active = active;
            }
        }
    }
}

/// Peers whose traffic a simulated broker no longer hears.
#[cfg(feature = "simulation")]
#[derive(Clone, Debug, Default)]
pub(crate) struct CutPeers(Arc<arc_swap::ArcSwap<std::collections::BTreeSet<ozzy_proto::NodeId>>>);

#[cfg(feature = "simulation")]
impl CutPeers {
    /// Whether traffic from `peer` still arrives.
    pub(crate) fn hears(&self, peer: ozzy_proto::NodeId) -> bool {
        !self.0.load().contains(&peer)
    }
}

#[derive(Clone, Debug, Default)]
pub(super) enum Time {
    #[default]
    System,
    #[cfg(feature = "simulation")]
    Manual {
        clock: ozzy_runtime::replicated::SdkClock,
        /// Wall time when `clock` is at zero. A test moves it to step the wall
        /// clock.
        epoch_millis: Arc<AtomicU64>,
    },
}

/// Monotonic time since it was started, on the system's clock or that of a
/// simulation.
#[derive(Clone, Debug)]
pub(crate) enum Timer {
    System(Instant),
    #[cfg(feature = "simulation")]
    Manual {
        clock: ozzy_runtime::replicated::SdkClock,
        origin: Duration,
    },
}

impl Time {
    /// The clock of an SDK owner inside this broker.
    pub(super) fn sdk_clock(&self) -> ozzy_runtime::replicated::SdkClock {
        match self {
            Self::System => ozzy_runtime::replicated::SdkClock::default(),
            #[cfg(feature = "simulation")]
            Self::Manual { clock, .. } => clock.clone(),
        }
    }

    pub(super) fn start(&self) -> Timer {
        match self {
            Self::System => Timer::System(Instant::now()),
            #[cfg(feature = "simulation")]
            Self::Manual { clock, .. } => Timer::Manual {
                clock: clock.clone(),
                origin: clock.now(),
            },
        }
    }

    pub(super) fn timestamp(&self) -> u64 {
        match self {
            Self::System => SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
            #[cfg(feature = "simulation")]
            Self::Manual {
                clock,
                epoch_millis,
            } => epoch_millis
                .load(Ordering::Relaxed)
                .saturating_add(u64::try_from(clock.now().as_millis()).unwrap_or(u64::MAX)),
        }
    }
}

impl Timer {
    pub(crate) fn elapsed(&self) -> Duration {
        match self {
            Self::System(start) => start.elapsed(),
            #[cfg(feature = "simulation")]
            Self::Manual { clock, origin } => clock.now().saturating_sub(*origin),
        }
    }

    /// One alarm on this timer's clock, re-armed in place for each deadline.
    pub(crate) fn alarm(&self) -> Alarm {
        let wait = match self {
            Self::System(start) => Wait::System {
                start: *start,
                sleep: Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(
                    *start,
                ))),
            },
            #[cfg(feature = "simulation")]
            Self::Manual { clock, origin } => Wait::Manual {
                clock: clock.clone(),
                origin: *origin,
                until: None,
            },
        };
        Alarm { wait, armed: None }
    }
}

/// Fires once the clock reaches the deadline it was last polled with. Polling
/// with a new deadline moves the same registration instead of making another.
pub(crate) struct Alarm {
    wait: Wait,
    /// The deadline the registration is for, until it fires.
    armed: Option<Duration>,
}

enum Wait {
    System {
        start: Instant,
        sleep: Pin<Box<tokio::time::Sleep>>,
    },
    #[cfg(feature = "simulation")]
    Manual {
        clock: ozzy_runtime::replicated::SdkClock,
        origin: Duration,
        until: Option<Pin<Box<dyn Future<Output = ()>>>>,
    },
}

impl Alarm {
    /// Ready once `deadline` since the start has passed. Without a deadline,
    /// never ready.
    pub(crate) fn poll_at(
        &mut self,
        cx: &mut task::Context<'_>,
        deadline: Option<Duration>,
    ) -> Poll<()> {
        let Some(deadline) = deadline else {
            self.armed = None;
            return Poll::Pending;
        };
        // Moving the registration costs more than waking early once, so a
        // later deadline keeps the earlier wakeup and re-arms after it.
        if self.armed.is_none_or(|armed| deadline < armed) {
            self.armed = Some(deadline);
            self.wait.arm(deadline);
        }
        let fired = self.wait.poll(cx);
        if fired.is_ready() {
            self.armed = None;
        }
        fired
    }
}

impl Wait {
    fn arm(&mut self, deadline: Duration) {
        match self {
            Self::System { start, sleep } => {
                if let Some(at) = start.checked_add(deadline) {
                    sleep.as_mut().reset(at.into());
                }
            }
            #[cfg(feature = "simulation")]
            Self::Manual {
                clock,
                origin,
                until,
            } => {
                let clock = clock.clone();
                let at = origin.saturating_add(deadline);
                *until = Some(Box::pin(async move { clock.until(at).await }));
            }
        }
    }

    fn poll(&mut self, cx: &mut task::Context<'_>) -> Poll<()> {
        match self {
            Self::System { sleep, .. } => sleep.as_mut().poll(cx),
            #[cfg(feature = "simulation")]
            Self::Manual { until, .. } => until
                .as_mut()
                .map_or(Poll::Pending, |until| until.as_mut().poll(cx)),
        }
    }
}
