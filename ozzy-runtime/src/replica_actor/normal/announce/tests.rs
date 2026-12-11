use super::Announcements;
use ozzy_proto::GroupId;
use ozzy_replication::{Commit, Digest, OpNumber, Prefix, Scope};
use std::time::Duration;

fn commit(view: u64, op: u64) -> Commit {
    Commit {
        scope: Scope {
            group_id: GroupId::from_bytes([7; 16]),
            configuration_epoch: 1,
            configuration_digest: Digest::ZERO,
            view,
        },
        committed: Prefix {
            op: OpNumber(op),
            digest: Digest::ZERO,
        },
    }
}

const MS: Duration = Duration::from_millis(1);
const CARRY_WAIT: Duration = Duration::from_millis(10);

#[test]
fn a_carried_commit_needs_no_commit_of_its_own() {
    let mut announcements = Announcements::new(CARRY_WAIT);
    announcements.carry(1, commit(1, 5));
    assert!(!announcements.due(1, commit(1, 5), Duration::ZERO));
    assert!(!announcements.due(1, commit(1, 4), Duration::ZERO));
    assert_eq!(announcements.deadlines().min(), None);
}

#[test]
fn a_lagging_backup_gets_a_commit_after_the_wait() {
    let mut announcements = Announcements::new(CARRY_WAIT);
    let now = 100 * MS;
    assert!(!announcements.due(1, commit(1, 5), now));
    assert_eq!(announcements.deadlines().min(), Some(now + CARRY_WAIT));
    // The commit moved on, but the wait counts from the first lag.
    assert!(!announcements.due(1, commit(1, 6), now + CARRY_WAIT.saturating_sub(MS)));
    assert!(announcements.due(1, commit(1, 6), now + CARRY_WAIT));
    announcements.sent(1, commit(1, 6));
    assert!(!announcements.due(1, commit(1, 6), now + CARRY_WAIT));
    assert_eq!(announcements.deadlines().min(), None);
}

#[test]
fn hearing_a_commit_restarts_the_wait() {
    let mut announcements = Announcements::new(CARRY_WAIT);
    assert!(!announcements.due(2, commit(1, 5), Duration::ZERO));
    announcements.carry(2, commit(1, 4));
    assert_eq!(announcements.deadlines().min(), None);
    assert!(!announcements.due(2, commit(1, 5), 5 * MS));
    assert!(!announcements.due(2, commit(1, 5), 5 * MS + CARRY_WAIT.saturating_sub(MS)));
    assert!(announcements.due(2, commit(1, 5), 5 * MS + CARRY_WAIT));
}

#[test]
fn another_view_or_a_dropped_link_is_not_known() {
    let mut announcements = Announcements::new(CARRY_WAIT);
    announcements.sent(1, commit(1, 9));
    assert!(announcements.knows(1, commit(1, 9)));
    assert!(!announcements.knows(1, commit(2, 3)));
    assert!(!announcements.knows(2, commit(1, 9)));
    announcements.forget(1);
    assert!(!announcements.knows(1, commit(1, 9)));
}

#[test]
fn a_backup_stuck_past_its_deadline_leaves_the_others() {
    let mut announcements = Announcements::new(CARRY_WAIT);
    // Backup 1 has no link: its COMMIT came due and stays due.
    assert!(!announcements.due(1, commit(1, 5), Duration::ZERO));
    assert!(announcements.due(1, commit(1, 5), CARRY_WAIT));
    assert!(!announcements.due(2, commit(1, 5), 20 * MS));
    let mut deadlines: Vec<_> = announcements.deadlines().collect();
    deadlines.sort();
    assert_eq!(deadlines, [CARRY_WAIT, 20 * MS + CARRY_WAIT]);
}
