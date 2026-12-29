use super::clock::progress;
use super::*;
use ozzy_runtime::replicated::SdkClock;

#[tokio::test(flavor = "current_thread")]
async fn inproc_memory_storage_pause_uses_the_verified_progress_deadline() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut cluster = broker::Cluster::new(DeploymentMode::Single).await;
        let mut client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
        let mut reader = client.reader(true).await;
        let control = cluster.controls[0].clone();
        control.hold_completions(true);
        let release = tokio::spawn(async move {
            while control.pending_completions() == 0 {
                tokio::task::yield_now().await;
            }
            tokio::time::sleep(Duration::from_secs(6)).await;
            control.hold_completions(false);
        });
        let count = ozzy_sim::client::progress_timeout(
            Duration::from_secs(10),
            client.verified_progress(),
            cluster.verify_wave(&mut client, &mut reader, 0),
        )
        .await
        .expect("a bounded storage pause exceeded the verified-progress deadline");
        assert_eq!(count, 16);
        release.await.unwrap();
        reader.close().await.unwrap();
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("storage pause prevented clean shutdown");
}

#[tokio::test(flavor = "current_thread")]
async fn inproc_memory_device_cuts_with_held_completions_preserve_retry_identity() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            for power_loss in [false, true] {
                let clock = SdkClock::manual();
                let mut cluster = progress(
                    &clock,
                    broker::Cluster::configured(mode, Some(clock.clone()), |_| {}),
                )
                .await;
                let mut client = progress(
                    &clock,
                    Client::open_with_clock(&cluster.configs[0].0, &cluster.runtime, clock.clone()),
                )
                .await;
                let pending = progress(&clock, client.queue(0)).await;
                progress(&clock, client.confirm(pending)).await;
                let primary = progress(&clock, client.leader(0)).await;
                let index = cluster
                    .configs
                    .iter()
                    .position(|(config, _)| {
                        ozzy_proto::NodeId::from_bytes(
                            *config.identity.brokers[&config.plan.name].as_bytes(),
                        ) == primary
                    })
                    .unwrap();
                let control = cluster.controls[index].clone();
                control.hold_completions(true);
                let pending = progress(&clock, client.queue(1)).await;
                progress(&clock, async {
                    while control.pending_completions() == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                progress(&clock, cluster.crash(index, power_loss)).await;
                progress(&clock, client.confirm(pending)).await;
                progress(&clock, cluster.wait_recovered(index)).await;
                progress(&clock, client.replay()).await;
                let pending = progress(&clock, client.queue(2)).await;
                progress(&clock, client.confirm(pending)).await;
                progress(&clock, client.replay()).await;
                progress(&clock, client.close()).await;
                progress(&clock, cluster.shutdown()).await;
            }
        }
    })
    .await
    .expect("physical device cut prevented retry or recovery progress");
}

/// The deployment has a third broker that never starts. The two others elect
/// leaders, confirm records, and do so again after both restarted.
#[tokio::test(flavor = "current_thread")]
async fn two_brokers_start_and_restart_while_the_third_never_ran() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let runtime = WriterRuntime::new().unwrap();
        let root = PathBuf::from(format!("/ozzy-pair-{}", uuid::Uuid::now_v7()));
        let shape = broker::Shape {
            mode: DeploymentMode::Three,
            partitions: 4,
        };
        let mut pair = broker::deployment_with_resources(&root, shape, &broker::host(), |_| {});
        pair.truncate(2);
        let context = runtime.context().clone();
        let (mut brokers, _, mut images) =
            broker::start_images(context.clone(), pair.clone(), true).await;
        let mut client = Client::open_with_runtime(&pair[0].0, &runtime).await;
        for wave in 0..2 {
            let pending = client.queue(wave).await;
            client.confirm(pending).await;
            for broker in brokers.drain(..) {
                broker.shutdown().await.unwrap();
            }
            for (image, (checked, local)) in images.split_off(0).into_iter().zip(&pair) {
                let memory = broker::Memory::new(image.await.unwrap(), true);
                let started =
                    broker::start_image(context.clone(), checked.clone(), local.clone(), memory);
                let (broker, _, image) = started.await;
                brokers.push(broker);
                images.push(image);
            }
            client.replay().await;
        }
        client.close().await;
        for broker in brokers {
            broker.shutdown().await.unwrap();
        }
    })
    .await
    .expect("two of three brokers made no bounded progress");
}
