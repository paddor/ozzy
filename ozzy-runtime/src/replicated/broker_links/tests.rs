use super::*;
use ozzy_proto::{EnvelopeLimits, data::DataLimits};

/// Three brokers whose endpoints are never bound: each dial retries every
/// 100 ms.
fn unanswered() -> BrokerLinksConfig {
    let data = DataLimits {
        envelope: EnvelopeLimits {
            max_metadata_bytes: 16 * 1024,
            max_payload_bytes: 1024,
        },
        max_records: 4,
        max_parts: 4,
        max_record_bytes: 1024,
    };
    let parameters = handshake::Parameters::streaming(data, handshake::PRODUCER).unwrap();
    let name = ozzy_proto::RequestId::new();
    BrokerLinksConfig {
        local: NodeId::from_bytes([1; 16]),
        brokers: (0..3_u8)
            .map(|index| BrokerAddress {
                node: NodeId::from_bytes([index + 2; 16]),
                endpoint: format!("inproc://unanswered-{name}-{index}")
                    .parse()
                    .unwrap(),
                data_endpoint: format!("inproc://unanswered-data-{name}-{index}")
                    .parse()
                    .unwrap(),
                reader_endpoint: None,
            })
            .collect(),
        parameters,
        requests: 4,
        control_bytes: 1024 * 1024,
        routing_bytes: 1024 * 1024,
        append: None,
        reader: None,
        maximum_partitions: 1,
        request_timeout: Duration::from_millis(200),
        retry_interval: Duration::from_millis(10),
        clock: SdkClock::default(),
    }
}

#[tokio::test]
async fn links_survive_an_owner_stall_during_reconnects() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let runtime = WriterRuntime::new().unwrap();
        let links = BrokerLinks::connect(&runtime, unanswered()).await.unwrap();
        // Hold the owner thread across several dial retries to every broker.
        runtime
            .on_owner(|| async { std::thread::sleep(Duration::from_millis(700)) })
            .await
            .unwrap();
        assert!(matches!(
            links.topic("orders").await,
            Err(BrokerLinkError::Timeout)
        ));
        links.shutdown().await.unwrap();
    })
    .await
    .expect("links stalled after an owner stall");
}

/// A writing owner opens one writer lane per further SDK owner, each on its
/// own owner thread, and hands them to partition writers in turn.
#[tokio::test]
async fn writer_lanes_run_on_their_own_owner_threads() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let owners = std::num::NonZeroUsize::new(3).unwrap();
        let runtime = WriterRuntime::with_owners(owners).unwrap();
        let mut config = unanswered();
        config.append = Some(AppendLinkLimits {
            writers: 4,
            requests: 4,
            records: 16,
            bytes: 1024 * 1024,
        });
        let links = BrokerLinks::connect(&runtime, config.clone())
            .await
            .unwrap();
        assert_eq!(links.socket_count(), 6);
        let mut threads = Vec::new();
        for turn in 0..6 {
            let lane = links.writer_lane();
            assert_eq!(lane.is_none(), turn % 3 == 0, "turn {turn}");
            let owner = lane.as_ref().unwrap_or(&links).runtime().clone();
            let name = owner
                .on_owner(|| async { std::thread::current().name().map(str::to_owned) })
                .await
                .flatten()
                .unwrap();
            threads.push(name);
        }
        assert_eq!(threads, ["ozzy/sdk", "ozzy/sdk/1", "ozzy/sdk/2"].repeat(2),);
        links.shutdown().await.unwrap();

        // Links that never write open no lanes.
        config.append = None;
        let readers = BrokerLinks::connect(&runtime, config).await.unwrap();
        assert_eq!(readers.socket_count(), 2);
        assert!(readers.writer_lane().is_none());
        readers.shutdown().await.unwrap();
    })
    .await
    .expect("writer lanes stalled");
}
