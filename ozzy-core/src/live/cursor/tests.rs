use super::*;

const QUIET: Duration = Duration::from_secs(1);
const SILENCE: Duration = Duration::from_secs(LIVE_QUIETS as u64);
const T0: Duration = Duration::ZERO;

const fn replay(from: u64, limit: Option<u64>) -> Replay {
    Replay { from, limit }
}

/// A cursor that replayed `[start, next)` and then went live.
fn live(start: u64, next: u64) -> LiveCursor {
    let mut cursor = LiveCursor::new(start, QUIET);
    if next > start {
        assert_eq!(
            cursor.replayed(start, next - start, T0),
            Ok(Replayed::Deliver { skip: 0 })
        );
    }
    assert_eq!(
        cursor.publication(next, 1, T0),
        Ok(Publication::Deliver { skip: 0 })
    );
    for _ in 1..LIVE_RUN {
        assert!(cursor.replay().is_some());
        assert_eq!(cursor.publication(next, 1, T0), Ok(Publication::Drop));
    }
    assert_eq!(cursor.replay(), None);
    cursor
}

#[test]
fn a_new_cursor_replays_from_its_exact_start_without_a_limit() {
    let cursor = LiveCursor::new(7, QUIET);
    assert_eq!(cursor.next(), 7);
    assert_eq!(cursor.replay(), Some(replay(7, None)));
    assert!(!cursor.is_paused());
    assert_eq!(cursor.deadline(), None);
}

#[test]
fn replay_ends_after_a_run_of_publications_that_leave_no_gap() {
    // Contiguous, overlapping, and fully delivered publications all prove
    // that the live stream covers the cursor from here on.
    for (first, records, decision, next) in [
        (10, 4, Publication::Deliver { skip: 0 }, 14),
        (8, 4, Publication::Deliver { skip: 2 }, 12),
        (3, 4, Publication::Drop, 10),
        (6, 4, Publication::Drop, 10),
    ] {
        let mut cursor = LiveCursor::new(0, QUIET);
        assert_eq!(
            cursor.replayed(0, 10, T0),
            Ok(Replayed::Deliver { skip: 0 })
        );
        assert_eq!(cursor.publication(first, records, T0), Ok(decision));
        assert_eq!(cursor.next(), next);
        for _ in 1..LIVE_RUN {
            assert_eq!(cursor.replay(), Some(replay(next, None)), "a run so far");
            assert_eq!(
                cursor.publication(first, records, T0),
                Ok(Publication::Drop)
            );
        }
        assert_eq!(cursor.replay(), None, "live delivery cancels replay");
        assert_eq!(cursor.replayed(next, 1, T0), Ok(Replayed::Ignore));
        assert_eq!(cursor.next(), next);
    }
}

#[test]
fn rare_publications_leave_replay_open_and_deliver_each_record_once() {
    let mut cursor = LiveCursor::new(0, QUIET);
    cursor.accepted(0, T0);
    let mut at = T0;
    for offset in 0..u64::from(4 * LIVE_RUN) {
        at += SILENCE;
        // Either path may be first. The other brings a duplicate.
        if offset % 2 == 0 {
            assert_eq!(
                cursor.publication(offset, 1, at),
                Ok(Publication::Deliver { skip: 0 })
            );
            assert_eq!(cursor.replayed(offset, 1, at), Ok(Replayed::Ignore));
        } else {
            assert_eq!(
                cursor.replayed(offset, 1, at),
                Ok(Replayed::Deliver { skip: 0 })
            );
            assert_eq!(cursor.publication(offset, 1, at), Ok(Publication::Drop));
        }
        assert_eq!(cursor.next(), offset + 1);
        assert_eq!(cursor.replay(), Some(replay(offset + 1, None)));
        assert!(!cursor.tick(at + SILENCE), "replay covers the silence");
    }
    // Silence ends a run: only as many without any end replay.
    for run in 1..=LIVE_RUN {
        assert!(cursor.replay().is_some());
        let next = cursor.next();
        let from = if run == 1 { at + SILENCE } else { at };
        at = from + SILENCE / 2;
        assert_eq!(
            cursor.publication(next, 1, at),
            Ok(Publication::Deliver { skip: 0 })
        );
    }
    assert_eq!(cursor.replay(), None);
    assert_eq!(cursor.deadline(), Some(at + SILENCE));
}

#[test]
fn replay_that_live_delivery_overtook_brings_only_the_rest() {
    let mut cursor = LiveCursor::new(0, QUIET);
    assert_eq!(
        cursor.publication(0, 5, T0),
        Ok(Publication::Deliver { skip: 0 })
    );
    assert_eq!(cursor.replayed(0, 5, T0), Ok(Replayed::Ignore));
    assert_eq!(cursor.replayed(3, 4, T0), Ok(Replayed::Deliver { skip: 2 }));
    assert_eq!(cursor.next(), 7);
    assert_eq!(cursor.replayed(8, 1, T0), Err(CursorError::Replay));
    assert_eq!(cursor.publication(9, 3, T0), Ok(Publication::Hold));
    assert_eq!(
        cursor.replayed(5, 6, T0),
        Ok(Replayed::DeliverThenHeld {
            skip: 2,
            held: Some(2)
        })
    );
    assert_eq!(cursor.next(), 12);
}

#[test]
fn a_gap_holds_one_publication_and_bounds_replay_at_its_first_record() {
    let mut cursor = LiveCursor::new(0, QUIET);
    assert_eq!(cursor.publication(100, 5, T0), Ok(Publication::Hold));
    assert!(cursor.is_paused());
    assert_eq!(cursor.replay(), Some(replay(0, Some(100))));
    assert_eq!(cursor.publication(105, 5, T0), Err(CursorError::Paused));

    assert_eq!(
        cursor.replayed(0, 60, T0),
        Ok(Replayed::Deliver { skip: 0 })
    );
    assert_eq!(cursor.replay(), Some(replay(60, Some(40))));
    assert_eq!(
        cursor.replayed(60, 40, T0),
        Ok(Replayed::DeliverThenHeld {
            skip: 0,
            held: Some(0)
        })
    );
    assert_eq!(cursor.next(), 105);
    assert!(!cursor.is_paused());
    assert_eq!(cursor.replay(), None);
}

#[test]
fn replay_beyond_its_limit_trims_or_releases_the_held_publication() {
    for (records, held, next) in [(103, Some(3), 105), (105, None, 105), (120, None, 120)] {
        let mut cursor = LiveCursor::new(0, QUIET);
        assert_eq!(cursor.publication(100, 5, T0), Ok(Publication::Hold));
        assert_eq!(
            cursor.replayed(0, records, T0),
            Ok(Replayed::DeliverThenHeld { skip: 0, held })
        );
        assert_eq!(cursor.next(), next);
        assert_eq!(cursor.replay(), None);
    }
}

#[test]
fn live_delivery_is_contiguous_and_every_loss_returns_to_bounded_replay() {
    let mut cursor = live(0, 10);
    assert_eq!(cursor.next(), 11);
    assert_eq!(
        cursor.publication(11, 3, T0),
        Ok(Publication::Deliver { skip: 0 })
    );
    assert_eq!(cursor.publication(11, 3, T0), Ok(Publication::Drop));
    assert_eq!(
        cursor.publication(12, 4, T0),
        Ok(Publication::Deliver { skip: 2 })
    );
    assert_eq!(cursor.next(), 16);

    // A full queue lost publications. Repair, resume, then lose more.
    for (first, records) in [(20, 2), (30, 1)] {
        let from = cursor.next();
        assert_eq!(
            cursor.publication(first, records, T0),
            Ok(Publication::Hold)
        );
        assert_eq!(cursor.replay(), Some(replay(from, Some(first - from))));
        assert_eq!(
            cursor.replayed(from, first - from, T0),
            Ok(Replayed::DeliverThenHeld {
                skip: 0,
                held: Some(0)
            })
        );
        assert_eq!(cursor.next(), first + records);
        assert_eq!(cursor.replay(), None);
    }
}

#[test]
fn silence_probes_for_a_lost_final_publication_and_duplicates_cannot_delay_it() {
    let mut cursor = live(0, 10);
    assert_eq!(cursor.deadline(), Some(SILENCE));
    assert!(!cursor.tick(SILENCE.checked_sub(Duration::from_nanos(1)).unwrap()));
    assert_eq!(cursor.replay(), None);

    let later = SILENCE * 9 / 10;
    assert_eq!(cursor.publication(10, 1, later), Ok(Publication::Drop));
    assert_eq!(cursor.deadline(), Some(SILENCE));
    assert_eq!(
        cursor.publication(11, 1, later),
        Ok(Publication::Deliver { skip: 0 })
    );
    assert_eq!(cursor.deadline(), Some(later + SILENCE));
    assert!(!cursor.tick(SILENCE));

    assert!(cursor.tick(later + SILENCE));
    assert_eq!(cursor.replay(), Some(replay(12, None)));
    assert_eq!(cursor.deadline(), None);
    assert!(!cursor.tick(later + 2 * SILENCE), "already replaying");

    // The lost final record arrives by replay. The cursor stays parked in
    // replay until the live stream proves itself again.
    assert_eq!(
        cursor.replayed(12, 1, later + SILENCE),
        Ok(Replayed::Deliver { skip: 0 })
    );
    assert_eq!(cursor.replay(), Some(replay(13, None)));
    assert_eq!(
        cursor.publication(13, 1, later + 2 * SILENCE),
        Ok(Publication::Deliver { skip: 0 })
    );
    for _ in 1..LIVE_RUN {
        assert_eq!(
            cursor.publication(13, 1, later + 2 * SILENCE),
            Ok(Publication::Drop)
        );
    }
    assert_eq!(cursor.replay(), None);
    assert_eq!(cursor.deadline(), Some(later + 3 * SILENCE));
}

#[test]
fn a_publication_without_room_ends_live_delivery_at_once() {
    let mut cursor = live(0, 10);
    assert!(cursor.lost());
    assert_eq!(cursor.replay(), Some(replay(11, None)));
    assert!(!cursor.lost(), "the open replay brings the records");
    assert_eq!(
        cursor.replayed(11, 2, T0),
        Ok(Replayed::Deliver { skip: 0 })
    );

    // A held publication already names the gap.
    assert_eq!(cursor.publication(20, 1, T0), Ok(Publication::Hold));
    assert!(!cursor.lost());
    assert_eq!(cursor.replay(), Some(replay(13, Some(7))));
}

#[test]
fn a_source_change_releases_held_state_and_replays_from_the_cursor() {
    let mut held = LiveCursor::new(0, QUIET);
    assert_eq!(held.replayed(0, 4, T0), Ok(Replayed::Deliver { skip: 0 }));
    assert_eq!(held.publication(9, 1, T0), Ok(Publication::Hold));
    held.source_changed();
    assert!(!held.is_paused());
    assert_eq!(held.replay(), Some(replay(4, None)));

    let mut cursor = live(0, 4);
    cursor.source_changed();
    assert_eq!(cursor.replay(), Some(replay(5, None)));
    assert_eq!(cursor.deadline(), None, "old live progress is forgotten");
    assert_eq!(cursor.replayed(5, 2, T0), Ok(Replayed::Deliver { skip: 0 }));
    assert_eq!(cursor.next(), 7);
}

#[test]
fn an_accepted_replay_silent_short_of_its_end_probes_with_doubling_waits() {
    let mut cursor = LiveCursor::new(0, QUIET);
    assert_eq!(cursor.deadline(), None, "no accepted replay yet");
    let mut at = T0;
    for wait in [1, 2, 4, 8, 16, 32, 64, 64] {
        cursor.accepted(3, at);
        assert_eq!(cursor.deadline(), Some(at + wait * QUIET));
        assert!(!cursor.tick(at + wait * QUIET / 2));
        at += wait * QUIET;
        assert!(cursor.tick(at), "the final replay message was lost");
        assert_eq!(cursor.replay(), Some(replay(0, None)));
        assert_eq!(cursor.deadline(), None, "until the next acceptance");
        assert!(!cursor.tick(at));
    }

    // Delivery restarts the clock and the backoff.
    cursor.accepted(3, at);
    assert_eq!(
        cursor.replayed(0, 1, at + QUIET / 4),
        Ok(Replayed::Deliver { skip: 0 })
    );
    assert_eq!(cursor.deadline(), Some(at + QUIET / 4 + QUIET));
    assert_eq!(
        cursor.replayed(1, 2, at + QUIET),
        Ok(Replayed::Deliver { skip: 0 })
    );
    assert_eq!(cursor.deadline(), None, "replay reached the accepted end");
    assert!(!cursor.tick(at + 100 * QUIET));
}

#[test]
fn a_replay_that_brings_history_slowly_is_not_taken_for_silent() {
    let mut cursor = LiveCursor::new(0, QUIET);
    let mut at = T0;
    let mut next = 0;
    cursor.accepted(1000, at);
    let mut bring = |cursor: &mut LiveCursor, after: Duration| {
        assert!(
            cursor
                .deadline()
                .is_some_and(|deadline| at + after <= deadline)
        );
        at += after;
        assert_eq!(
            cursor.replayed(next, 1, at),
            Ok(Replayed::Deliver { skip: 0 })
        );
        next += 1;
        at
    };

    // A busy broker takes nearly as long as the first wait, then longer.
    let heard = bring(&mut cursor, QUIET * 3 / 4);
    assert_eq!(cursor.deadline(), Some(heard + 3 * QUIET));
    let heard = bring(&mut cursor, 3 * QUIET);
    assert_eq!(cursor.deadline(), Some(heard + 12 * QUIET));

    // One quick message does not make it a quick replay, many do.
    let heard = bring(&mut cursor, T0);
    assert_eq!(cursor.deadline(), Some(heard + 12 * QUIET * 7 / 8));
    for _ in 0..30 {
        bring(&mut cursor, T0);
    }
    let heard = bring(&mut cursor, T0);
    assert_eq!(cursor.deadline(), Some(heard + QUIET));

    // No pace makes the wait longer than the doubling does.
    let heard = bring(&mut cursor, QUIET);
    assert_eq!(cursor.deadline(), Some(heard + 4 * QUIET));
    assert!(cursor.tick(heard + 4 * QUIET));
    cursor.accepted(1000, heard + 4 * QUIET);
    assert_eq!(cursor.deadline(), Some(heard + 4 * QUIET + 8 * QUIET));
    assert_eq!(
        cursor.replayed(next, 1, heard + 100 * QUIET),
        Ok(Replayed::Deliver { skip: 0 })
    );
    assert_eq!(cursor.deadline(), Some(heard + 100 * QUIET + 64 * QUIET));
}

#[test]
fn a_reader_without_anything_to_catch_up_on_learns_no_pace() {
    let mut cursor = LiveCursor::new(0, QUIET);
    cursor.accepted(0, T0);
    // Records come minutes apart, and replay brings each at once.
    for record in 0..3 {
        let at = Duration::from_secs(600) * (record as u32 + 1);
        assert_eq!(
            cursor.replayed(record, 1, at),
            Ok(Replayed::Deliver { skip: 0 })
        );
    }
    let at = Duration::from_secs(1900);
    cursor.accepted(9, at);
    assert_eq!(cursor.deadline(), Some(at + QUIET));
}

#[test]
fn a_held_publication_extends_the_records_an_accepted_replay_owes() {
    for end in [0, 2, 9] {
        let mut cursor = LiveCursor::new(0, QUIET);
        assert_eq!(cursor.publication(5, 1, T0), Ok(Publication::Hold));
        assert_eq!(cursor.deadline(), None, "no accepted replay yet");
        cursor.accepted(end, T0);
        assert_eq!(cursor.deadline(), Some(T0 + QUIET));
        assert_eq!(
            cursor.replayed(0, 5, T0),
            Ok(Replayed::DeliverThenHeld {
                skip: 0,
                held: Some(0)
            })
        );
        assert_eq!(cursor.next(), 6);
        assert_eq!(cursor.replay(), None);
        assert_eq!(cursor.deadline(), Some(T0 + SILENCE), "live silence only");
    }
}

#[test]
fn a_caught_up_live_or_moved_replay_owes_nothing() {
    let mut caught_up = LiveCursor::new(4, QUIET);
    caught_up.accepted(4, T0);
    assert_eq!(caught_up.deadline(), None);

    let mut cursor = live(0, 4);
    cursor.accepted(9, T0);
    assert_eq!(cursor.deadline(), Some(T0 + SILENCE), "live silence only");

    let mut moved = LiveCursor::new(0, QUIET);
    moved.accepted(9, T0);
    moved.source_changed();
    assert_eq!(moved.deadline(), None);
}

#[test]
fn contract_violations_change_nothing() {
    let mut cursor = LiveCursor::new(5, QUIET);
    for (first, records) in [(6, 1), (7, 2)] {
        assert_eq!(
            cursor.replayed(first, records, T0),
            Err(CursorError::Replay)
        );
    }
    assert_eq!(cursor.replayed(5, 0, T0), Err(CursorError::Range));
    assert_eq!(cursor.replayed(5, u64::MAX, T0), Err(CursorError::Range));
    assert_eq!(cursor.publication(5, 0, T0), Err(CursorError::Range));
    assert_eq!(cursor.publication(u64::MAX, 2, T0), Err(CursorError::Range));
    assert_eq!(cursor.next(), 5);
    assert_eq!(cursor.replay(), Some(replay(5, None)));
}
