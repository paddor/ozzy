use super::*;

/// More partitions than a membership reply names in the smallest metadata
/// frame a client may accept.
const PARTITIONS: u32 = 12;

fn consumer_limits(max_metadata_bytes: usize) -> DataLimits {
    let mut limits = limits();
    limits.envelope.max_metadata_bytes = max_metadata_bytes;
    limits
}

async fn consumer(cluster: &Cluster, metadata: usize) -> BrokerLinks {
    role_links_with_config(
        &cluster.runtime,
        &cluster.configs[0].0,
        handshake::CONSUMER,
        consumer_limits(metadata),
        |config| {
            config.parameters.capabilities |= handshake::OWNER_GROUPS | handshake::OWNER_PROGRESS;
            config.parameters.required_capabilities |=
                handshake::OWNER_GROUPS | handshake::OWNER_PROGRESS;
        },
    )
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn a_consumer_that_cannot_take_its_whole_plan_is_refused_and_the_broker_serves_on() {
    let cluster = Cluster::configured(DeploymentMode::Single, None, |config| {
        config.topics.get_mut("orders").unwrap().partitions = PARTITIONS;
    })
    .await;
    let small = consumer(&cluster, 512).await;
    let metadata = live_many(&cluster.brokers, "read the topic", small.topic("orders"))
        .await
        .unwrap();
    let routes = small.routes(metadata).await.unwrap();
    let coordinator = routes.metadata().coordinator("workers");
    let (leader, authority) = authority(&cluster, &routes, coordinator.number).await;
    let refused = live_many(
        &cluster.brokers,
        "refuse the small consumer",
        small.group_join(
            leader,
            group::JoinRequest {
                authority,
                coordinator: coordinator.incarnation,
                name: "workers".into(),
                member: ConsumerMemberId::from_bytes([1; 16]),
                join: OperationId::from_bytes([1; 16]),
                group: None,
                mode: Mode::Join,
                initial: Start::Earliest,
                owned: Vec::new(),
            },
        ),
    )
    .await;
    assert!(
        matches!(
            refused,
            Err(BrokerLinkError::Rejected {
                code: ozzy_proto::nack::code::MALFORMED,
                retry: ozzy_proto::nack::RetryClass::Permanent,
                ..
            })
        ),
        "{refused:?}"
    );

    // It never became a member, so the next one gets every partition.
    let large = consumer(&cluster, 16 * 1024).await;
    let plan = join(&cluster, &large, &routes, 2, Mode::Join, Vec::new(), true).await;
    assert_eq!(plan.targets.len(), PARTITIONS as usize);
    assert!(plan.targets.iter().all(|target| target.activatable));

    drop(routes);
    small.shutdown().await.unwrap();
    large.shutdown().await.unwrap();
    cluster.shutdown().await;
}
