//! A client on a broker's host reaches that broker over its local
//! endpoints and the other brokers over their main ones.

use super::*;

fn local_endpoints() -> ozzy_config::LocalEndpoints {
    let name = Uuid::now_v7();
    ozzy_config::LocalEndpoints {
        peer: format!("inproc://{name}-local-peer"),
        data_peer: format!("inproc://{name}-local-data"),
        reader_pub: format!("inproc://{name}-local-readers"),
    }
}

/// Links of a client beside the broker of `checked`.
async fn links_beside(runtime: &WriterRuntime, checked: &CheckedConfig) -> BrokerLinks {
    let roles = handshake::PRODUCER | handshake::CONSUMER;
    role_links_with_config(runtime, checked, roles, limits(), |config| {
        let name = &checked.plan.name;
        let node = NodeId::from_bytes(*checked.identity.brokers[name].as_bytes());
        let endpoints = &checked.deployment.deployment().brokers[name].endpoints;
        let (peer, data, reader) = endpoints.client(true);
        let address = (config.brokers.iter_mut())
            .find(|address| address.node == node)
            .unwrap();
        address.endpoint = peer.parse().unwrap();
        address.data_endpoint = data.parse().unwrap();
        address.reader_endpoint = Some(reader.unwrap().parse().unwrap());
    })
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn a_client_beside_a_broker_writes_and_reads_over_its_local_endpoints() {
    for mode in [DeploymentMode::Single, DeploymentMode::Three] {
        tokio::time::timeout(Duration::from_secs(30), beside(mode))
            .await
            .unwrap();
    }
}

async fn beside(mode: DeploymentMode) {
    let root = tempfile::tempdir().unwrap();
    let runtime = WriterRuntime::new().unwrap();
    let deployment = deployment_with(root.path(), mode, 3, |config| {
        for broker in config.brokers.values_mut() {
            broker.endpoints.local = Some(local_endpoints());
        }
    });
    let sdk = links_beside(&runtime, &deployment[0].0).await;
    let brokers = start_brokers(&runtime, deployment).await;
    let mut writer = live_many(
        &brokers,
        "open writer",
        SharedTopicWriter::open(
            &sdk,
            "orders",
            SharedTopicWriterConfig::new(limits()),
            RetryPolicy::default(),
        ),
    )
    .await
    .unwrap();
    let mut reader = live_many(
        &brokers,
        "open reader",
        TopicReader::open(sdk.clone(), "orders", TopicReaderConfig::default()),
    )
    .await
    .unwrap();
    let metadata = writer.metadata().clone();
    let mut expected = vec![live::History::new(); 3];
    let mut positions = vec![0; 3];
    // One record per partition and wave. Every broker leads a partition in
    // three-broker mode, so a wave that arrives without replay came live
    // from each broker's reader PUB, the local one included.
    let mut live_waves = 0;
    for wave in 0.. {
        let replayed = reader.stats().replayed_records;
        let inputs = live::inputs(&metadata, &mut expected, wave, 1);
        live::write(&brokers, &mut writer, inputs).await;
        live::read(&brokers, &mut reader, &expected, &mut positions).await;
        if reader.stats().replayed_records == replayed {
            live_waves += 1;
        } else {
            assert_eq!(
                live_waves,
                0,
                "a live reader replayed: {:?}",
                reader.stats()
            );
        }
        if live_waves == 4 {
            break;
        }
    }
    assert!(reader.stats().live_records >= 12, "{:?}", reader.stats());
    live_many(&brokers, "close reader", reader.close())
        .await
        .unwrap();
    live_many(&brokers, "close writer", writer.close())
        .await
        .unwrap();
    sdk.shutdown().await.unwrap();
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
}
