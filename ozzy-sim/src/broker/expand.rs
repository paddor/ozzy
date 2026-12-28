//! A single broker's memory image converted as `ozzy expand` converts its
//! stores.

use super::{device, pump};
use ozzy_broker::{CheckedConfig, JournalPlan, expand_topics};
use ozzy_config::BrokerIdentity;
use ozzy_io::Local;
use ozzy_io::simulation::{Image, ImageLimits};

/// Convert the first `stores` partition stores of `single`'s broker, in
/// plan order, into the source copies `three` configures, or every store,
/// the catalog topic, and every created topic with `None`. Fewer stores leave
/// the image as a stop in the middle of `expand` would.
pub async fn expand_image(
    configs: (&CheckedConfig, &CheckedConfig),
    local: &BrokerIdentity,
    image: Image,
    limits: ImageLimits,
    stores: Option<usize>,
) -> Image {
    let (single, three) = configs;
    let old = JournalPlan::from_trusted_deployment(single, local).unwrap();
    let new = JournalPlan::from_trusted_deployment(three, local).unwrap();
    let (controller, mut clients) = device(single, 1, image, limits);
    let (storage, _, task) = pump(controller, true);
    let io = Local::new(clients.pop().unwrap());
    let count = stores.unwrap_or(new.partitions.len());
    for partition in new.partitions.iter().take(count) {
        let before = old
            .partitions
            .iter()
            .find(|old| old.placement.directory == partition.placement.directory)
            .unwrap();
        Box::pin(before.expand_store(partition, io.clone()))
            .await
            .unwrap();
    }
    if stores.is_none() {
        for shard in &three.plan.shards {
            Box::pin(expand_topics((&old, &new), shard, io.clone()))
                .await
                .unwrap();
        }
    }
    drop(io);
    storage.stop();
    task.await.unwrap()
}
