//! A primary whose device takes longer for one answer than any timeout. Its
//! copy waits as long as that device works on what it asked for, and no longer.

use super::*;
use ozzy_io::Operation;

/// A device that does one job at a time.
pub(super) struct Device {
    /// How long each job takes, unless the device hangs.
    job: Option<Duration>,
    /// The job it works on, and when that is done.
    current: Option<(JobId, Duration)>,
    /// Jobs that never end, on a device where others take no time.
    hung: Vec<JobId>,
    /// There come more of them: all reads.
    reads_hang: bool,
}

impl Device {
    const fn new(job: Duration) -> Self {
        Self {
            job: Some(job),
            current: None,
            hung: Vec::new(),
            reads_hang: false,
        }
    }

    /// Hang with what there is to read now.
    fn hang(&mut self, controller: &mut Controller) {
        for (id, _) in controller.jobs() {
            let operation = controller.operation(id).map(Operation::unprotected);
            if matches!(operation, Some(Operation::Read { .. })) && !self.hung.contains(&id) {
                self.hung.push(id);
            }
        }
    }

    pub(super) fn work(&mut self, controller: &mut Controller, now: Duration) {
        let Some(job) = self.job else {
            return;
        };
        if job.is_zero() {
            if self.reads_hang {
                self.hang(controller);
            }
            return settle(controller, &self.hung);
        }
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
            self.step(Duration::from_millis(10));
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

/// One job may hang while the device does all others. The copies that wait for
/// it give their turns to one whose primary is well.
#[test]
fn jobs_that_hang_beside_others_do_not_keep_the_turns_for_good() {
    let mut brokers = Brokers::new(7);
    brokers.create();
    brokers.leave_behind(&[0, 3, 1]);
    brokers.lost = vec![brokers.groups[1].id];
    assert!(brokers.run_until(|brokers| brokers.asked.len() == AT_ONCE));
    brokers.lost.clear();
    brokers.slow = Some(Device {
        reads_hang: true,
        ..Device::new(Duration::ZERO)
    });
    for _ in 0..300 {
        if brokers.slow.as_ref().unwrap().hung.len() == AT_ONCE {
            break;
        }
        brokers.step(Duration::from_micros(100));
    }
    let device = brokers.slow.as_mut().unwrap();
    assert_eq!(device.hung.len(), AT_ONCE);
    device.reads_hang = false;

    let hangs = brokers.now;
    while !brokers.follows(1) {
        let passed = brokers.now.checked_sub(hangs).unwrap();
        assert!(passed < Duration::from_secs(80), "{:?}", brokers.pending);
        // The device goes on with the work of others.
        brokers.append(&[6], b"served");
        for _ in 0..40 {
            brokers.step(Duration::from_millis(20));
        }
    }
    let last = brokers.pending.unwrap().checked_sub(hangs).unwrap();
    assert!(last > Duration::from_secs(50), "{last:?}");

    // They go on once the jobs end.
    brokers.slow = None;
    let behind = [0, 3];
    assert!(brokers.pass_until(|brokers| behind.iter().all(|&group| brokers.follows(group))));
    brokers.append(&[0, 1, 3], b"voted");
    brokers.close();
}

/// The primary reads again what got lost, and that may take as long.
#[test]
fn an_answer_that_a_slow_primary_lost_costs_no_new_attempt() {
    for lost in [0, 6] {
        let mut brokers = left_behind();
        brokers.slow = Some(Device::new(Duration::from_millis(300)));
        brokers.lost.clear();
        brokers.loses = Some(lost);
        assert!(brokers.within(120, |brokers| brokers.follows(0)), "{lost}");
        assert_eq!((brokers.offers, brokers.loses), (1, None), "{lost}");
        brokers.slow = None;
        brokers.close();
    }
}
