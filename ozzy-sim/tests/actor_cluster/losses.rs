//! Brokers that lose their stores, or stop in order, while the others
//! restart too.

use super::one_partition;

/// Copies whose stores are gone take their history from the others and vote
/// again, and leaders that stopped in order resume. No confirmed operation
/// is lost, and every copy serves at the end.
#[test]
fn lost_stores_are_rebuilt_while_leaders_resume() {
    let report = one_partition(1, "none", "losses");
    let found = report.recoveries;
    assert!(
        found.lost >= 1 && found.rebuilt >= 1 && found.resumable >= 1,
        "{report:?}"
    );
    eprintln!("{report:?}");
}
