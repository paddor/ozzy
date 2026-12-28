use super::*;
use ozzy_proto::MessageId;

const ACTIVE: u64 = 100;

/// `count` rows with every third one from the active segment, in an order
/// that has nothing to do with their operations.
fn held(window: usize, count: u64) -> Held {
    let mut held = Held::new(PartitionIncarnation::from_bytes([1; 16]), window, &[]);
    for schedule in 0..count {
        let key = ReleaseKey {
            millis: schedule.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32,
            schedule,
        };
        let record = PendingSchedule {
            operation: if schedule % 3 == 0 { ACTIVE } else { 1 },
            index: 0,
            bytes: 1,
            message_id: MessageId::from_bytes([2; 16]),
        };
        held.recent.insert(key, record);
    }
    held
}

/// A sealed segment leaves the first rows by release key in memory, as many as
/// the window holds, and none past what was loaded before.
#[test]
fn sealing_keeps_the_first_window_of_rows() {
    for window in [1, 2, 7, 40, 100] {
        for loaded in [None, Some(0), Some(5), Some(59)] {
            let mut held = held(window, 90);
            let (active, mut sealed): (Rows, Rows) = std::mem::take(&mut held.recent)
                .into_iter()
                .partition(|(_, record)| record.operation >= ACTIVE);
            held.recent = active.clone();
            held.recent.extend(sealed.clone());
            // One sealed row in four was there before, from another segment.
            let loaded = loaded.map(|at| *sealed.keys().nth(at).unwrap());
            for (key, record) in sealed.clone().into_iter().step_by(4) {
                if loaded.is_none_or(|loaded| key <= loaded) && held.sealed.len() < window {
                    held.recent.remove(&key);
                    held.sealed.insert(key, record);
                }
            }
            held.loaded = loaded;
            let last = *sealed.last_key_value().unwrap().0;
            held.segments = vec![Sealed {
                first: 1,
                last: 1,
                key: last,
            }];

            held.seal_recent(ACTIVE);
            held.settle();
            sealed.retain(|key, _| loaded.is_none_or(|loaded| *key <= loaded));
            let cut = sealed.len() > window;
            let kept: Rows = sealed.into_iter().take(window).collect();
            let bound = if cut {
                kept.last_key_value().map(|(key, _)| *key)
            } else {
                loaded.filter(|loaded| *loaded < last)
            };
            assert_eq!(held.recent, active);
            assert_eq!(held.sealed, kept, "window {window}, loaded {loaded:?}");
            assert_eq!(held.loaded, bound, "window {window}, loaded {loaded:?}");
        }
    }
}
