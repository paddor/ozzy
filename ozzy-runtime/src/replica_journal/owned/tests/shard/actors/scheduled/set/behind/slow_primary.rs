//! A primary whose device takes longer for one answer than any timeout. Its
//! copy waits as long as that device works on what it asked for, and no longer.

use super::*;

/// A device that does one job at a time.
pub(super) struct Device {
    /// How long each job takes, unless the device hangs.
    job: Option<Duration>,
    /// The job it works on, and when that is done.
    current: Option<(JobId, Duration)>,
}

impl Device {
    const fn new(job: Duration) -> Self {
        Self {
            job: Some(job),
            current: None,
        }
    }

    pub(super) fn work(&mut self, controller: &mut Controller, now: Duration) {
        let Some(job) = self.job else {
            return;
        };
        if let Some((id, _)) = self.current.take_if(|(_, done)| *done <= now) {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
        if self.current.is_none() {
            let next = controller.jobs().first().map(|&(id, _)| id);
            self.current = next.map(|id| (id, now + job));
        }
    }
}

/// A copy that is behind a log of more than two segments.
fn left_behind() -> Brokers {
    let mut brokers = Brokers::new(1);
    brokers.create();
    brokers.lost = vec![brokers.groups[0].id];
    brokers.retire(&[0]);
    for _ in 0..2 * FILL {
        brokers.append(&[0], &BODY);
    }
    brokers
}

impl Brokers {
    /// Pass at most `seconds` until `done`.
    pub(super) fn within(&mut self, seconds: u64, mut done: impl FnMut(&Self) -> bool) -> bool {
        let end = self.now + Duration::from_secs(seconds);
        while self.now < end {
            if done(self) {
                return true;
            }
            self.step(Duration::from_millis(5));
        }
        false
    }
}

/// The copy takes the log in one go: another attempt would start from zero.
#[test]
fn a_copy_catches_up_with_a_primary_whose_device_is_slow() {
    for pair in [false, true] {
        for job in [300, 600] {
            let context = format!("pair={pair} job={job}");
            let mut brokers = left_behind();
            brokers.pair = pair;
            brokers.slow = Some(Device::new(Duration::from_millis(job)));
            brokers.lost.clear();
            let caught_up = brokers.within(120, |brokers| brokers.follows(0));
            let status = brokers.status(COPIES, 0);
            assert!(caught_up, "{context}: {status:?}");
            assert_eq!(brokers.offers, 1, "{context}");
            brokers.slow = None;
            brokers.append(&[0], b"voted");
            brokers.close();
        }
    }
}

/// The copy hears nothing more of a device that hangs, once the primary
/// suspects it. Then it gives up as if its primary was silent.
#[test]
fn a_primary_whose_device_hangs_does_not_keep_its_copy_waiting() {
    let mut brokers = left_behind();
    brokers.slow = Some(Device::new(Duration::from_millis(300)));
    brokers.lost.clear();
    assert!(brokers.within(60, |brokers| brokers.offers > 0));
    assert!(brokers.within(60, |brokers| brokers.pending == Some(brokers.now)));

    brokers.slow.as_mut().unwrap().job = None;
    let hangs = brokers.now;
    brokers.asked.clear();
    assert!(brokers.within(5, |brokers| !brokers.asked.is_empty()));
    let last = brokers.pending.unwrap().checked_sub(hangs).unwrap();
    assert!(last <= Duration::from_millis(1_300), "{last:?}");
}
