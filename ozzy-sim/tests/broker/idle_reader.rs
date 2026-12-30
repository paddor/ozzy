//! Readers of one application share its connection to each broker.

use super::*;
use ozzy_runtime::replicated::TopicReader;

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

/// A partition answers one client request of this kind at a time, and the
/// others of its shard wait behind the one it refused. Broker time stands
/// still, so no timer has the shard look at them again.
#[tokio::test(flavor = "current_thread")]
async fn readers_that_close_together_need_no_timer() {
    const CLIENTS: usize = 6;
    tokio::time::timeout(Duration::from_secs(60), async {
        let clock = SdkClock::manual();
        let configured =
            broker::Cluster::configured(DeploymentMode::Single, Some(clock.clone()), |_| {});
        let cluster = progress(&clock, configured).await;
        let mut readers = Vec::new();
        let mut clients = Vec::new();
        for _ in 0..CLIENTS {
            let client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime);
            let client = progress(&clock, client).await;
            for _ in 0..2 {
                let mut reader = client.reader(false).await;
                progress(&clock, reader.subscribed()).await.unwrap();
                readers.push(reader);
            }
            clients.push(client);
        }
        let closed = futures::future::join_all(readers.iter_mut().map(TopicReader::close));
        let closed = tokio::time::timeout(Duration::from_secs(4), closed).await;
        let closed = closed.expect("a refused request waits for a timer");
        assert!(closed.into_iter().all(|closed| closed.is_ok()));
        for client in clients {
            client.close().await;
        }
        cluster.shutdown().await;
    })
    .await
    .expect("closing readers made no bounded progress");
}
