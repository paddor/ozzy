//! Brokers that lose their stores, or stop in order, while the others
//! restart too.

use super::one_partition;

/// Copies whose stores are gone take their history from the others and vote
/// again, and leaders that stopped in order resume. No confirmed operation
/// is lost, and every copy serves at the end.
#[test]
fn lost_stores_are_rebuilt_while_leaders_resume() {
    rebuilds("losses");
}

/// The same while the partition retires records, so a copy asks for history
/// that its leader no longer has.
#[test]
fn lost_stores_are_rebuilt_from_retained_records() {
    rebuilds("losses-retention");
}

fn rebuilds(scenario: &'static str) {
    let report = one_partition(1, "none", scenario);
    let found = report.recoveries;
    assert!(
        found.lost >= 1 && found.rebuilt >= 1 && found.resumable >= 1,
        "{report:?}"
    );
    eprintln!("{report:?}");
}
