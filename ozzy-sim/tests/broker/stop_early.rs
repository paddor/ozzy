//! A broker is told to stop while it still opens the topics it recorded.

use super::runtime_topics::{PARTITIONS, class, settled, spec, status};
use super::*;
use ozzy_config::LogState;

/// Topics to open at each start. The lane runs one of their jobs at a time.
const TOPICS: u8 = 6;

#[tokio::test(flavor = "current_thread")]
async fn a_broker_stops_while_it_opens_its_topics() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = broker::Cluster::configured(DeploymentMode::Single, None, |config| {
            let mut class = class();
            class.max_topics = usize::from(TOPICS);
            class.max_partitions = usize::from(TOPICS) * PARTITIONS as usize;
            config.runtime_topics = Some(class);
            for broker in config.brokers.values_mut() {
                for device in broker.devices.values_mut() {
                    device.workers.progress_jobs = 1;
                }
            }
        })
        .await;
        cluster.brokers[0].ready().await.unwrap();
        let mut topics = Vec::new();
        for id in 1..=TOPICS {
            let topic = spec(id, &format!("topic-{id}"));
            assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
            topics.push(status(&topic, LogState::Ready));
        }
        for _ in 0..4 {
            cluster.restart(0).await;
            // Whatever job runs now has its result when the shard stops.
            cluster.controls[0].hold_completions(true);
            while cluster.controls[0].pending_completions() == 0
                && cluster.brokers[0].topics() != topics
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let stopped = cluster.brokers[0].shutdown();
            tokio::time::sleep(Duration::from_millis(20)).await;
            cluster.controls[0].hold_completions(false);
            stopped.await.unwrap();
        }
        // It lost none of them.
        cluster.restart(0).await;
        settled(&cluster.brokers, &topics).await;
        cluster.shutdown().await;
    })
    .await
    .expect("a broker that opened topics did not stop");
}
