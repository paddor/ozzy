use super::*;
use ozzy_runtime::replicated::{ReaderStart, SdkClock, TopicReader, TopicReaderConfig};

#[tokio::test(flavor = "current_thread")]
async fn inproc_memory_manual_broker_time_drives_timestamp_seeks_and_age_retention() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let runtime = WriterRuntime::new().unwrap();
            let clock = SdkClock::manual();
            let context = ozzy_broker::ServingContext::simulated(
                runtime.context().clone(),
                clock.clone(),
                1_000_000,
            );
            let root = PathBuf::from(format!("/ozzy-clock-{}", uuid::Uuid::now_v7()));
            let resources = HostResources {
                cpus: BTreeMap::from([(0, Some(0))]),
                memory_nodes: [0].into(),
                memory_bytes: 16 << 30,
                linux_aio: true,
            };
            let configs = broker::deployment_with_resources(
                &root,
                broker::Shape {
                    mode,
                    partitions: 2,
                },
                &resources,
                |config| {
                    config.topics.get_mut("orders").unwrap().retention =
                        ozzy_config::TopicRetention {
                            max_age_secs: Some(10),
                            max_bytes: None,
                        };
                },
            );
            let checked = configs[0].0.clone();
            let (brokers, _, images) =
                progress(&clock, broker::start_images(context, configs, true)).await;
            let mut client = progress(&clock, Client::open_with_runtime(&checked, &runtime)).await;
            let pending = progress(&clock, client.queue(0)).await;
            progress(&clock, client.confirm(pending)).await;
            let mut reader = progress(&clock, client.reader(false)).await;
            progress(&clock, client.read(&mut reader, vec![0; 2])).await;
            reader.close().await.unwrap();
            let positions = client.positions();
            verify_future_seek(&clock, &client, &positions).await;
            client.discard_verified();
            let until = clock.now() + Duration::from_secs(15);
            progress(&clock, async {
                while clock.now() < until {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            progress(&clock, async {
                loop {
                    let floor = client.retained_floor().await;
                    if floor.get() == positions[0] as u64 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
            let pending = progress(&clock, client.queue(1)).await;
            progress(&clock, client.confirm(pending)).await;
            let floor = progress(&clock, client.retained_floor()).await;
            assert_eq!(
                floor.get(),
                positions[0] as u64,
                "age retirement ignored broker time"
            );
            progress(&clock, client.replay()).await;
            client.close().await;
            for broker in brokers {
                broker.shutdown().await.unwrap();
            }
            for image in images {
                image.await.unwrap();
            }
        }
    })
    .await
    .expect("manual broker time did not preserve bounded progress");
}

/// Most broker time one step may pass. Steps come at most every 2 ms, so broker
/// time runs at most ten times real time, and parts that run on real time, such
/// as OMQ reconnects and handshake retries, keep pace.
const MAX_STEP: Duration = Duration::from_millis(20);

/// Drive `operation` while broker time advances. Each step waits until no
/// broker, storage, or SDK thread of this process can run, so a busy host slows
/// broker time instead of outrunning the brokers. A step then goes to the next
/// deadline anything waits for, at most [`MAX_STEP`] on. Threads of other tests
/// in the same process hold time back too, so run these one process per test,
/// as Nextest does.
pub(super) async fn progress<T>(
    clock: &SdkClock,
    operation: impl std::future::Future<Output = T>,
) -> T {
    let _advancing = ozzy_sim::idle::Advancing::enter();
    let mut operation = std::pin::pin!(operation);
    let mut tick = tokio::time::interval(Duration::from_millis(2));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            result = &mut operation => return result,
            _ = tick.tick() => {
                // The operation waits too, so its own requests drain.
                while !ozzy_sim::idle::quiescent() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                let now = clock.now();
                let next = clock.next_deadline().unwrap_or(Duration::MAX);
                clock.advance(next.min(now + MAX_STEP)).unwrap();
            }
        }
    }
}

async fn verify_future_seek(clock: &SdkClock, client: &Client, positions: &[usize]) {
    // Fixed simulated epoch: real Unix timestamps would incorrectly
    // match this future seek and deliver a record instead of parking.
    let mut future = progress(
        clock,
        TopicReader::open(
            client.links.clone(),
            "orders",
            TopicReaderConfig {
                start: ReaderStart::Timestamp(1_100_000),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    progress(clock, async {
        loop {
            {
                let mut next = std::pin::pin!(future.next());
                assert!(futures::poll!(next.as_mut()).is_pending());
            }
            let checkpoint = future.checkpoint();
            if checkpoint.positions.len() == positions.len()
                && checkpoint.positions.iter().all(|(partition, offset)| {
                    offset.get() == positions[*partition as usize] as u64
                })
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    future.close().await.unwrap();
}
