use super::*;
use ozzy_proto::{EnvelopeLimits, nack};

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
        key: None,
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
                public_key: None,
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

/// Answer every HELLO to `address` as a broker of protocol `version` does.
async fn refuse(context: &omq_tokio::Context, address: &BrokerAddress, version: u8) {
    use ozzy_proto::{Opcode, VERSION, refuse_hello};
    let identity = crate::transport::peer_identity(address.node);
    let options = omq_tokio::Options::default().identity(identity);
    let socket = context.socket(omq_tokio::SocketType::Peer, options);
    socket.bind(address.endpoint.clone()).await.unwrap();
    let socket = socket.identity_routing().unwrap();
    let node = address.node;
    tokio::spawn(async move {
        while let Ok((peer, message)) = socket.recv_from().await {
            let mut hello: [u8; 64] = message.part_slice(0).unwrap().try_into().unwrap();
            assert_eq!((hello[4], hello[5]), (VERSION, Opcode::Hello as u8));
            hello[4] = version;
            let (_, mut answer) = refuse_hello(&[&hello, &[], &[]], node).unwrap();
            answer[4] = version;
            let frames = [Bytes::copy_from_slice(&answer), Bytes::new(), Bytes::new()];
            let _ = socket.try_send_to(&peer, omq_tokio::Message::multipart(frames));
        }
    });
}

/// A client of another protocol version learns that, and what each side speaks.
#[tokio::test]
async fn brokers_of_another_protocol_version_end_the_links_and_say_why() {
    let runtime = WriterRuntime::new().unwrap();
    let mut config = unanswered();
    config.request_timeout = Duration::from_secs(10);
    // The third broker is down.
    for address in &config.brokers[..2] {
        refuse(runtime.context(), address, 9).await;
    }
    let links = BrokerLinks::connect(&runtime, config).await.unwrap();
    let started = std::time::Instant::now();
    let failed = links.topic("orders").await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(5), "{failed}");
    let expected = "the broker speaks protocol version 9 and this program version 1";
    assert!(failed.to_string().contains(expected), "{failed}");
    let ended = links.shutdown().await.unwrap_err();
    assert!(ended.to_string().contains(expected), "{ended}");
}

fn open_request() -> producer::Open {
    producer::Open {
        authority: ozzy_proto::append::Authority {
            group_id: ozzy_proto::GroupId::from_bytes([1; 16]),
            config_epoch: 1,
            view: 0,
        },
        partition: ozzy_proto::PartitionIncarnation::from_bytes([2; 16]),
        producer: ozzy_proto::ProducerId::from_bytes([3; 16]),
        mode: producer::Mode::Resume,
        expected_epoch: None,
        operation: ozzy_proto::OperationId::from_bytes([4; 16]),
    }
}

/// A reader waits with a request per partition, and nobody may read it for a
/// while. Its requests then still pass on the slots they get.
#[tokio::test]
async fn a_caller_that_stops_polling_keeps_no_slot() {
    const REQUESTS: usize = 4;
    let runtime = WriterRuntime::new().unwrap();
    let mut config = unanswered();
    config.requests = 3 * REQUESTS;
    config.control_bytes = config.control_reservation_bytes().unwrap();
    config.clock = SdkClock::manual();
    let (clock, broker) = (config.clock.clone(), config.brokers[0].node);
    let links = BrokerLinks::connect(&runtime, config).await.unwrap();
    let mut deadline = clock.now();
    let mut started = Vec::new();
    // The first few take every slot. The others wait, longer than those.
    for _ in 0..4 {
        deadline += Duration::from_secs(1);
        for _ in 0..REQUESTS {
            let body = driver::Body::Open(open_request());
            let mut request = Box::pin(links.request_until(broker, body, deadline));
            assert!(futures::poll!(request.as_mut()).is_pending());
            started.push(request);
        }
    }
    // One that is gone never takes a slot.
    drop(started.split_off(3 * REQUESTS));
    let slots = &links.0.peers[&broker].slots;
    assert_eq!(slots.available_permits(), 0);
    clock.advance(Duration::from_secs(3)).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while slots.available_permits() < REQUESTS {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a request that nobody polls keeps its slot");
    for request in started {
        let result = request.await.map(|_| ());
        assert!(matches!(result, Err(BrokerLinkError::Timeout)));
    }
    links.shutdown().await.unwrap();
}

/// Requests that expire in the driver's queue time out like sent ones. A
/// caller takes any other error for the end of its links.
#[tokio::test]
async fn requests_that_expire_unsent_time_out() {
    const REQUESTS: usize = 32;
    let runtime = WriterRuntime::new().unwrap();
    let mut config = unanswered();
    // The brokers share the slots evenly.
    config.requests = 3 * REQUESTS;
    config.control_bytes = config.control_reservation_bytes().unwrap();
    config.clock = SdkClock::manual();
    let (clock, broker) = (config.clock.clone(), config.brokers[0].node);
    let deadline = clock.now() + config.request_timeout;
    let links = BrokerLinks::connect(&runtime, config).await.unwrap();
    let open = open_request();
    let mut requests: Vec<_> = (0..REQUESTS)
        .map(|_| Box::pin(links.request(broker, driver::Body::Open(open))))
        .collect();
    for request in &mut requests {
        assert!(futures::poll!(request.as_mut()).is_pending());
    }
    let slots = &links.0.peers[&broker].slots;
    assert_eq!(slots.available_permits(), 0);
    clock.advance(deadline).unwrap();
    // The driver ends every request before any caller looks at its own clock.
    tokio::time::timeout(Duration::from_secs(10), async {
        while slots.available_permits() < REQUESTS {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the driver kept an expired request");
    for request in requests {
        let result = request.await.map(|_| ());
        assert!(
            matches!(result, Err(BrokerLinkError::Timeout)),
            "{result:?}"
        );
    }
    links.shutdown().await.unwrap();
}

/// A partition writer that starts while a link is down refuses what the broker
/// would, by the limits of the last link.
#[tokio::test]
async fn what_a_broker_takes_is_known_after_its_link_is_gone() {
    let runtime = WriterRuntime::new().unwrap();
    let config = unanswered();
    let (broker, remote) = (config.brokers[0].node, config.parameters);
    let links = BrokerLinks::connect(&runtime, config).await.unwrap();
    assert_eq!(links.receive_limits(broker), None);

    let peer = &links.0.peers[&broker];
    peer.install(Some(Established {
        session: LinkSessionId::from_bytes([7; 16]),
        remote,
        send: remote.receive,
    }));
    peer.install(None);
    assert_eq!(links.link(broker), None);
    assert_eq!(links.receive_limits(broker), Some(remote.receive));
    links.shutdown().await.unwrap();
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

/// A dropped shutdown stops only the waiting, also for the lanes.
#[tokio::test]
async fn a_canceled_shutdown_still_closes_every_writer_lane() {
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
        let links = BrokerLinks::connect(&runtime, config).await.unwrap();
        let _ = futures::poll!(Box::pin(links.shutdown()));
        links.0.lanes.torn_down().await.unwrap();
    })
    .await
    .expect("a writer lane stayed open");
}

/// One-partition topic `id` on the first broker of `config`.
fn topic_on(config: &BrokerLinksConfig, id: u8) -> TopicMetadata {
    use ozzy_proto::{GroupId, PartitionIncarnation, TopicId, directory};
    let broker = &config.brokers[0];
    let page = directory::TopicPage {
        id: TopicId::from_bytes([id; 16]),
        name: format!("topic{id}"),
        partitioner_seed: 7,
        total: 1,
        coordinators: 1,
        policy: Policy::LocalDurable,
        max_delay_millis: None,
        brokers: vec![directory::BrokerEndpoint {
            node: broker.node,
            peer: broker.endpoint.to_string(),
            reader_pub: "inproc://unanswered-reader".into(),
        }],
        first: 0,
        partitions: vec![directory::TopicPartition {
            number: 0,
            group: GroupId::from_bytes([id; 16]),
            config_epoch: 1,
            incarnation: PartitionIncarnation::from_bytes([id; 16]),
            members: vec![broker.node],
        }],
    };
    TopicMetadata::from_pages([page], 1).unwrap()
}

/// A forgotten topic gives back its route room on the links and on every
/// writer lane.
#[tokio::test]
async fn a_forgotten_topic_gives_back_its_route_room_on_every_lane() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let owners = std::num::NonZeroUsize::new(2).unwrap();
        let runtime = WriterRuntime::with_owners(owners).unwrap();
        let mut config = unanswered();
        config.parameters.capabilities |= handshake::OWNER_ROUTING;
        config.append = Some(AppendLinkLimits {
            writers: 4,
            requests: 4,
            records: 16,
            bytes: 1024 * 1024,
        });
        let links = BrokerLinks::connect(&runtime, config.clone())
            .await
            .unwrap();
        let lanes = [links.writer_lane(), links.writer_lane()];
        let lane = lanes.into_iter().flatten().next().unwrap();
        let first = topic_on(&config, 1);
        assert_eq!(links.routed_topics().await.unwrap(), []);
        let mut held = Vec::new();
        for owner in [&links, &lane] {
            held.push(owner.routes(first.clone()).await.unwrap());
            let routed = [(first.id(), first.name().to_owned())];
            assert_eq!(owner.routed_topics().await.unwrap(), routed);
            let second = owner.routes(topic_on(&config, 2)).await;
            assert!(matches!(second, Err(BrokerLinkError::Partitions { .. })));
        }
        // An unknown topic changes nothing.
        let unknown = ozzy_proto::TopicId::from_bytes([9; 16]);
        links.forget_topic(unknown).await.unwrap();
        let second = lane.routes(topic_on(&config, 2)).await;
        assert!(matches!(second, Err(BrokerLinkError::Partitions { .. })));
        assert!(held.iter().all(|routes| routes.grown().unwrap().is_none()));
        links.forget_topic(first.id()).await.unwrap();
        for (owner, held) in [&links, &lane].into_iter().zip(held) {
            owner.routes(topic_on(&config, 2)).await.unwrap();
            let gone = held.grown().unwrap_err();
            let code = nack::code::UNKNOWN_TOPIC;
            assert!(matches!(gone, BrokerLinkError::Rejected { code: told, .. } if told == code));
        }
        links.shutdown().await.unwrap();
    })
    .await
    .expect("forgetting a topic stalled");
}
