//! What is wrong, and what every broker does.

use super::{Answer, Brokers, Said, print};
use crate::health::problems;
use std::time::Duration;

/// Time between the two looks that rates need.
const APART: Duration = Duration::from_secs(1);

pub(super) async fn status(brokers: &Brokers) -> Answer {
    let mut cluster = brokers.cluster();
    brokers.ask_all(&mut cluster, &[]).await;
    tokio::time::sleep(APART).await;
    brokers.ask_all(&mut cluster, &[]).await;
    let problems = problems(&cluster);
    Answer {
        worst: problems.first().map(|problem| problem.severity),
        said: Said::Status {
            brokers: print::brokers(&cluster),
            problems: print::problems(&problems),
        },
    }
}
