//! Partitions that a gateway serves, kept in a state of the test's own.

use super::groups::{keeping, with_own_topics};
use super::transactions::left;
use super::*;
use crate::leading::{Keeping, Kept, Leading, Record};
use crate::writing::Outgoing;
use bytes::Bytes;
use ozzy::MessageId;
use tokio::time::Instant;

const RECORDS: usize = 1000;

/// Counts its records, and takes a millisecond for each.
struct Slow(usize);

impl Kept for Slow {
    fn load(&mut self, _now: Instant, _read: &Record<'_>) {
        std::thread::sleep(Duration::from_millis(1));
        self.0 += 1;
    }

    fn follow(&mut self, _now: Instant, _read: &Record<'_>) {}

    fn take_writes(&mut self) -> Vec<Outgoing> {
        Vec::new()
    }

    fn written(&mut self, _now: Instant, _id: u64, _offset: Option<u64>) {}

    fn sweep(&mut self, _wall: i64) {}
}

/// A large partition takes longer to load than the next record may take to
/// come.
#[tokio::test(flavor = "current_thread")]
async fn a_partition_may_load_for_long_as_long_as_records_come() {
    let brokers = with_own_topics(DeploymentMode::Single, &[(GROUPS, 1)]).await;
    let (fixture, _listener) = fixture(brokers).await;
    let record = || (MessageId::new(), vec![Bytes::from_static(b"kept")]);
    let records = std::iter::repeat_with(record).take(RECORDS).collect();
    left(&fixture, GROUPS, 0, records).await;
    let keeping = Keeping {
        load_wait: Duration::from_millis(300),
        ..keeping()
    };
    let node = fixture.brokers.node(0);
    let leading = Leading::new(fixture.links.clone(), node, GROUPS, keeping);
    let loaded = async {
        let mut taken = 0;
        while taken < RECORDS {
            tokio::time::sleep(Duration::from_millis(10)).await;
            leading.each(|_, _, slow: &mut Slow| taken = slow.0);
        }
        taken
    };
    let taken = tokio::select! {
        never = leading.run(|| Slow(0)) => match never {},
        taken = tokio::time::timeout(Duration::from_secs(30), loaded) => taken,
    };
    assert_eq!(taken.expect("the partition never loaded"), RECORDS);
    fixture.shutdown().await;
}
