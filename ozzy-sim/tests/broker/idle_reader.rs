//! Readers of one application share its connection to each broker.

use super::*;

/// Records of each partition: many more than a reader's inbox takes.
const RECORDS: u32 = 400;

/// One reader stops reading in the middle of its history. The other one,
/// whose records come over the same connection, reads to the end meanwhile.
/// Then the first goes on, without a loss or a repeat, though no new record
/// arrives to tell it what it lacks.
#[tokio::test(flavor = "current_thread")]
async fn a_reader_nobody_reads_does_not_hold_up_another() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let cluster = broker::Cluster::configured(DeploymentMode::Single, None, |_| {}).await;
        let mut client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
        let pending = client.queue_large(1, 1).await;
        client.confirm(pending).await;
        let start = vec![0; client.positions().len()];

        // Its inbox fills up with records that came after it subscribed.
        let mut idle = client.reader(false).await;
        idle.subscribed().await.unwrap();
        let pending = client.queue_large(2, RECORDS).await;
        client.confirm(pending).await;
        let mut busy = client.reader(false).await;
        let read = client.read(&mut busy, start.clone());
        tokio::time::timeout(Duration::from_secs(20), read)
            .await
            .expect("the idle reader holds up the other one");
        client.read(&mut idle, start).await;

        // Both follow what is written from here on.
        let positions = client.positions();
        let pending = client.queue(3).await;
        client.confirm(pending).await;
        client.read(&mut idle, positions.clone()).await;
        client.read(&mut busy, positions).await;
        idle.close().await.unwrap();
        busy.close().await.unwrap();
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("two readers made no bounded progress");
}
