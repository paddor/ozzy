//! How long a copy waits for its primary before it asks anew.

use super::pace;
use ozzy_proto::RequestId;
use ozzy_replication::driver::Timing;
use std::time::Duration;

/// How many of the longest election timeouts a primary may work on one request,
/// at first and at most.
const WORK: [u32; 2] = [8, 64];

/// Two limits. Each doubles when it was too short, for a slow primary.
#[derive(Debug)]
pub(super) struct Patience {
    /// How long the primary may leave the copy without a sign of what it
    /// asked for.
    silence: Duration,
    /// How long the primary may say that it works on one request. One job may
    /// hang while the device does all others, and other copies want the turn.
    work: Duration,
    /// The request it says so about, and until when that counts.
    pending: Option<(RequestId, Duration)>,
}

impl Patience {
    pub(super) fn new(timing: &Timing) -> Self {
        Self {
            silence: pace(timing).stalled,
            work: timing.max_election_timeout.saturating_mul(WORK[0]),
            pending: None,
        }
    }

    pub(super) const fn silence(&self) -> Duration {
        self.silence
    }

    /// The primary says that it works on `request`. Whether the copy goes on
    /// waiting for that.
    pub(super) fn believes(&mut self, request: RequestId, now: Duration) -> bool {
        let known = self.pending.filter(|(known, _)| *known == request);
        let pending = known.unwrap_or((request, now.saturating_add(self.work)));
        self.pending = Some(pending);
        now < pending.1
    }

    /// The primary served what it worked on.
    pub(super) const fn served(&mut self) {
        self.pending = None;
    }

    /// The copy gave up at `now`.
    pub(super) fn lost(&mut self, timing: &Timing, now: Duration) {
        let longest = timing.max_election_timeout;
        if (self.pending.take()).is_some_and(|(_, until)| until <= now) {
            let most = longest.saturating_mul(WORK[1]);
            self.work = self.work.saturating_mul(2).min(most);
        }
        let most = longest / 2;
        self.silence = (self.silence * 2).min(most.max(self.silence));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONGEST: Duration = Duration::from_secs(8);

    fn timing() -> Timing {
        Timing {
            heartbeat: Duration::from_millis(100),
            retransmit: Duration::from_millis(100),
            primary_timeout: Duration::from_secs(1),
            slow_timeout: Duration::from_secs(1),
            election_timeout: Duration::from_secs(2),
            max_election_timeout: LONGEST,
        }
    }

    #[test]
    fn a_primary_gets_more_time_for_a_request_only_after_it_needed_more() {
        let timing = timing();
        let mut patience = Patience::new(&timing);
        let mut now = Duration::ZERO;
        let mut ask = (1..).map(|id| RequestId::from_bytes([id; 16]));
        for limit in [8, 16, 32, 64, 64] {
            let request = ask.next().unwrap();
            assert!(patience.believes(request, now));
            // What it repeats begins nothing anew.
            now += LONGEST * (limit - 1);
            assert!(patience.believes(request, now), "{limit}");
            now += LONGEST;
            assert!(!patience.believes(request, now), "{limit}");
            patience.lost(&timing, now);
        }

        // Neither a request it served nor its silence says that it needs more.
        let mut patience = Patience::new(&timing);
        assert!(patience.believes(ask.next().unwrap(), now));
        patience.served();
        now += LONGEST * 100;
        patience.lost(&timing, now);
        let request = ask.next().unwrap();
        assert!(patience.believes(request, now));
        assert!(!patience.believes(request, now + LONGEST * 8));
    }
}
