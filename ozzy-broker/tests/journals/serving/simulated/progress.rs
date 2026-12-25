use super::*;
use ozzy_proto::nack::{RetryClass, code};
use ozzy_proto::{ConsumerGroupId, ConsumerMemberId, progress};
use ozzy_runtime::replicated::{BrokerLinkError, ProgressError};

#[tokio::test(flavor = "current_thread")]
async fn production_progress_negotiates_and_fences_unassigned_consumers_in_all_modes() {
    for mode in [DeploymentMode::Single, DeploymentMode::Three] {
        let runtime = WriterRuntime::new().unwrap();
        let root = std::path::PathBuf::from(format!("/ozzy-progress-{}", Uuid::now_v7()));
        let deployment = deployment(&root, mode, 1);
        let consumer = role_links_with_config(
            &runtime,
            &deployment[0].0,
            handshake::CONSUMER,
            limits(),
            |config| {
                config.parameters.capabilities |= handshake::OWNER_PROGRESS;
                config.parameters.required_capabilities |= handshake::OWNER_PROGRESS;
                config.reader = None;
            },
        )
        .await;
        let (brokers, _) = Box::pin(start_controlled(&runtime, deployment, true)).await;
        let topic = live_many(
            &brokers,
            "progress source metadata",
            consumer.topic("orders"),
        )
        .await
        .unwrap();
        let source = topic.partition(0).unwrap();
        let routes = consumer.routes(topic.clone()).await.unwrap();
        routes.interest(0).unwrap();
        let result = live_many(&brokers, "reject unassigned processing", async {
            loop {
                tokio::task::yield_now().await;
                let Some(route) = routes.route(0).unwrap() else {
                    continue;
                };
                let Some(leader) = route.leader else {
                    continue;
                };
                let request = progress::Request {
                    authority: ozzy_proto::append::Authority {
                        group_id: source.group,
                        config_epoch: source.config_epoch,
                        view: route.view,
                    },
                    assignment: progress::Assignment {
                        group: ConsumerGroupId::from_bytes([61; 16]),
                        partition: source.incarnation,
                        member: ConsumerMemberId::from_bytes([62; 16]),
                        epoch: 1,
                    },
                    policy: topic.policy(),
                    cursor: None,
                };
                let result = consumer.group_progress(leader, request).await;
                // Routing can become visible before source initialization
                // finishes, or name the leader whose restart moves the view.
                // Those refusals confirm no progress.
                if !matches!(
                    result,
                    Err(BrokerLinkError::Rejected {
                        code: code::CAPACITY,
                        retry: RetryClass::AfterBackoff,
                        ..
                    } | BrokerLinkError::Rejected {
                        code: code::STALE_AUTHORITY,
                        retry: RetryClass::AfterAuthorityRefresh,
                        ..
                    })
                ) {
                    break result;
                }
            }
        })
        .await;
        assert!(
            matches!(
                result,
                Err(BrokerLinkError::Progress(ProgressError::Fenced))
            ),
            "{mode:?}: {result:?}"
        );
        assert_eq!(consumer.socket_count(), 2);
        consumer.shutdown().await.unwrap();
        for broker in brokers {
            broker.shutdown().await.unwrap();
        }
    }
}
