//! What a leader keeps for later leaves room for what it is asked to do now.

use super::*;
use ozzy_config::ReadBytes;

/// The leader keeps its latest batches in memory for a copy that lacks some.
/// Here the partitions could keep many more of them than a shard has buffers,
/// as they do with the default budget once one shard leads some twenty busy
/// partitions. All waves confirm nevertheless.
#[tokio::test(flavor = "current_thread")]
async fn batches_kept_for_other_copies_do_not_stop_new_ones() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let cluster = broker::Cluster::configured(DeploymentMode::Three, None, |config| {
            for broker in config.brokers.values_mut() {
                for shard in &mut broker.topology.shards {
                    shard.budget.append_slots = 64;
                    shard.budget.read_bytes = ReadBytes::Bytes(64 * 1024);
                }
            }
        })
        .await;
        let mut client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
        for wave in 0..100 {
            // One batch for each partition.
            let pending = client.queue(wave).await;
            tokio::time::timeout(Duration::from_secs(20), client.confirm(pending))
                .await
                .unwrap_or_else(|_| panic!("wave {wave} does not confirm"));
        }
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("a hundred waves made no bounded progress");
}
