//! The broker's clocks: wall time, a monotonic origin, and whether the wall
//! time agrees with the other brokers.

use super::context::{Time, Timer};
use ozzy_proto::NodeId;
use ozzy_runtime::{
    frontend::{ClockNow, ClockSampling, ClockTrust, Service},
    replica_journal::ClockReading,
};

pub(super) struct Clocks {
    /// Where wall time comes from: the system, or a simulation.
    pub time: Time,
    /// Whether this broker's clock agrees with its peers.
    pub trust: ClockTrust,
    /// The monotonic origin of the readings.
    pub timer: Timer,
}

impl Clocks {
    /// Guarded against `peers`, or not at all for a single broker.
    pub(super) fn new(
        time: Time,
        peers: impl ExactSizeIterator<Item = NodeId>,
        tolerance_millis: u64,
    ) -> Self {
        Self {
            trust: if peers.len() == 0 {
                ClockTrust::unguarded()
            } else {
                ClockTrust::guarded(peers, tolerance_millis)
            },
            timer: time.start(),
            time,
        }
    }

    /// The clock a partition journal reads. Commands stamp with its wall time
    /// and decide only while it is trusted.
    pub(super) fn journal(&self) -> impl Fn() -> ClockReading + 'static + use<> {
        let (now, trust) = (self.now(), self.trust.clone());
        move || {
            let reading = now();
            ClockReading {
                wall_millis: reading.wall_millis,
                trusted: trust.trusted(|| reading),
                monotonic: reading.monotonic,
            }
        }
    }

    /// Sample this broker's clock against its peers, on the returned timer. A
    /// single broker has no peers and no guard.
    pub(super) fn install(
        &self,
        service: &mut Service,
        peers: impl ExactSizeIterator<Item = NodeId>,
    ) -> Timer {
        service.install_clock(ClockSampling::new(peers, self.trust.clone(), self.now()));
        self.timer.clone()
    }

    fn now(&self) -> impl Fn() -> ClockNow + 'static + use<> {
        let (time, timer) = (self.time.clone(), self.timer.clone());
        move || ClockNow {
            wall_millis: time.timestamp(),
            monotonic: timer.elapsed(),
        }
    }
}
