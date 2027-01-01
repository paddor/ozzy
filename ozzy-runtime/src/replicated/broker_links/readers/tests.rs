use super::*;
use ozzy_proto::{Envelope, GroupId, MessageId, PartitionIncarnation, RequestId, data::DataLimits};

fn config() -> BrokerLinksConfig {
    let data = DataLimits {
        envelope: EnvelopeLimits {
            max_metadata_bytes: 16 * 1024,
            max_payload_bytes: 1024,
        },
        max_records: 4,
        max_parts: 4,
        max_record_bytes: 1024,
    };
    let mut parameters = handshake::Parameters::streaming(data, handshake::CONSUMER).unwrap();
    parameters.capabilities |= handshake::OWNER_READ;
    BrokerLinksConfig {
        local: NodeId::from_bytes([1; 16]),
        key: None,
        brokers: vec![super::super::BrokerAddress {
            data_endpoint: "inproc://reader-unit-data".parse().unwrap(),
            reader_endpoint: None,
            public_key: None,
            node: NodeId::from_bytes([2; 16]),
            endpoint: "inproc://reader-inbox-unit".parse().unwrap(),
        }],
        parameters,
        requests: 4,
        control_bytes: 1024 * 1024,
        routing_bytes: 1024 * 1024,
        append: None,
        reader: Some(ReaderLinkLimits {
            subscriptions: 2,
            bytes: 1024 * 1024,
            queue_messages: 1,
        }),
        maximum_partitions: 1,
        request_timeout: std::time::Duration::from_secs(1),
        retry_interval: std::time::Duration::from_millis(10),
        clock: super::super::SdkClock::default(),
    }
}

/// Caller-side admission and the driver's registry, without the driver.
struct Readers {
    admission: Admission,
    registry: Registry,
}

impl Readers {
    fn new(config: &BrokerLinksConfig) -> Self {
        let admission = Admission::new(config).unwrap();
        let registry = Registry::new(config, &admission);
        Self {
            admission,
            registry,
        }
    }

    /// Take a slot, then install the inbox as the driver does.
    fn register(&self, id: SubscriptionId, prefix: Bytes) -> Result<Input, BrokerLinkError> {
        self.install(id, prefix, Arc::default())
    }

    fn install(
        &self,
        id: SubscriptionId,
        prefix: Bytes,
        changed: Arc<StateSignal>,
    ) -> Result<Input, BrokerLinkError> {
        let (input, lanes) = self.admission.inbox(id, changed)?;
        let inbox = input.inbox.clone();
        let registration = Registration {
            inbox,
            lanes,
            prefix,
        };
        self.registry.register(registration);
        Ok(input)
    }

    /// Push replay or a publication to one inbox, as the driver does.
    fn push(&self, input: &Input, message: &Message, live: bool) -> bool {
        let id = input.inbox.id;
        if live {
            let mut live = self.registry.live.borrow_mut();
            let lane = live.values_mut().find_map(|lanes| lanes.get_mut(&id));
            lane.unwrap().push(message)
        } else {
            let mut replay = self.registry.replay.borrow_mut();
            replay.get_mut(&id).unwrap().push(message)
        }
    }
}

fn readers() -> Readers {
    Readers::new(&config())
}

#[test]
fn an_inbox_rings_only_its_reader_and_freed_capacity_only_who_waits() {
    let readers = readers();
    let (ours, theirs) = (
        Arc::new(StateSignal::default()),
        Arc::new(StateSignal::default()),
    );
    let install = |prefix, changed: &Arc<StateSignal>| {
        let prefix = Bytes::from_static(prefix);
        (readers.install(SubscriptionId::new(), prefix, changed.clone())).unwrap()
    };
    let mut input = install(b"prefix", &ours);
    let _other = install(b"other", &theirs);
    select(&input, 1);
    let shared = &readers.admission.freed.changed;
    let (before, quiet, idle) = (ours.generation(), theirs.generation(), shared.generation());
    assert!(readers.push(&input, &records(&input, 1, 0), false));
    assert!(ours.generation() > before, "input rings its reader");
    assert_eq!(theirs.generation(), quiet, "another reader stays asleep");
    // Nobody waits for the slot and frames this frees.
    let current = Some(subscription(&input, 1));
    drop(input.pop(current).unwrap());
    assert_eq!(shared.generation(), idle, "unwanted capacity rings nobody");
    // The driver hears the next release once it waits, and no reader does.
    assert!(readers.push(&input, &records(&input, 1, 1), false));
    readers.admission.freed.want();
    let before = ours.generation();
    drop(input.pop(current).unwrap());
    assert!(
        shared.generation() > idle,
        "the driver hears freed capacity"
    );
    assert_eq!(ours.generation(), before, "its reader did not wait");
    // A reader hears the next release of its own frames once it waits.
    assert!(readers.push(&input, &records(&input, 1, 2), false));
    let kept = input.pop(current).unwrap();
    input.want_capacity();
    let (before, visit) = (ours.generation(), input.inbox.generation());
    drop(kept);
    assert!(
        ours.generation() > before,
        "a waiting reader hears its frames"
    );
    assert!(
        input.inbox.generation() > visit,
        "and visits this partition"
    );
    // Going live cancels a replay. With hundreds of readers, a wake for each
    // of the others would keep the driver busy.
    let before = ours.generation();
    (readers.registry).unselect(&reader::Unsubscribe {
        selected: input.inbox.selected().unwrap().2,
        cancel: reader::Cancel::Replay,
    });
    assert!(input.inbox.selected().is_none());
    assert_eq!(ours.generation(), before, "its reader asked for it");
    assert_eq!(theirs.generation(), quiet, "another reader stays asleep");
}

#[test]
fn declared_reader_reservation_admits_all_subscriptions_and_one_byte_less_does_not() {
    for brokers in [1, 3] {
        let mut config = config();
        config.brokers = (0..brokers)
            .map(|index| super::super::BrokerAddress {
                data_endpoint: "inproc://reader-unit-data".parse().unwrap(),
                reader_endpoint: None,
                public_key: None,
                node: NodeId::from_bytes([index as u8 + 2; 16]),
                endpoint: format!("inproc://reader-budget-{index}").parse().unwrap(),
            })
            .collect();
        let mut reader = config.reader.unwrap();
        reader.subscriptions = 4;
        reader.bytes = reader
            .reservation_bytes(config.parameters.receive, brokers)
            .unwrap();
        config.reader = Some(reader);
        let readers = Readers::new(&config);
        let entries = (0..4)
            .map(|index| {
                readers
                    .register(
                        SubscriptionId::from_bytes([index + 10; 16]),
                        Bytes::from_static(b"prefix"),
                    )
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(
            readers
                .register(
                    SubscriptionId::from_bytes([20; 16]),
                    Bytes::from_static(b"prefix")
                )
                .is_err()
        );
        assert_eq!(entries.len(), 4);
        config.reader.as_mut().unwrap().bytes -= 1;
        assert_eq!(Admission::capacity(&config).unwrap().0, 3);
        config.control_bytes = config.control_reservation_bytes().unwrap();
        config.validate().unwrap();
        config.reader.as_mut().unwrap().queue_messages = 0;
        assert!(config.validate().is_err());
    }
}

fn source() -> reader::Source {
    reader::Source {
        authority: ozzy_proto::data::Authority {
            group_id: GroupId::from_bytes([3; 16]),
            config_epoch: 1,
            view: 2,
        },
        partition: PartitionIncarnation::from_bytes([4; 16]),
        owner_epoch: 1,
    }
}

fn publication(offset: u64) -> Message {
    let mut metadata = Vec::with_capacity(1024);
    let mut payload = Vec::with_capacity(1024);
    let mut output = reader::RecordsEncoder::publication(
        Envelope {
            opcode: Opcode::RecordsPub,
            response: false,
            request_id: None,
            sender: NodeId::from_bytes([2; 16]),
            session: None,
        },
        reader::PublicationHeader {
            source: source(),
            first_offset: offset,
        },
        &mut metadata,
        &mut payload,
        DataLimits::default(),
    )
    .unwrap();
    output
        .push_raw(MessageId::from_bytes([5; 16]), b"body")
        .unwrap();
    let header = output.finish().unwrap();
    crate::native_frames::message(
        &reader::publication_topic(source()),
        header,
        &metadata,
        Bytes::from(payload),
    )
}

fn broker() -> NodeId {
    NodeId::from_bytes([2; 16])
}

fn subscription(input: &Input, generation: u128) -> reader::Subscription {
    reader::Subscription {
        id: input.inbox.id,
        generation,
    }
}

/// Select `generation` as the driver does when it sends its SUBSCRIBE.
fn select(input: &Input, generation: u128) {
    input.inbox.select(
        Sent {
            broker: broker(),
            session: LinkSessionId::from_bytes([6; 16]),
            request: RequestId::from_bytes(generation.to_be_bytes()),
        },
        reader::Subscribed {
            subscription: subscription(input, generation),
            source: source(),
            resolved_offset: 0,
            confirmed_end: 0,
        },
    );
}

/// One replay frame of `generation`.
fn records(input: &Input, generation: u128, offset: u64) -> Message {
    let mut metadata = Vec::with_capacity(1024);
    let mut payload = Vec::with_capacity(1024);
    let mut output = reader::RecordsEncoder::new(
        Envelope {
            opcode: Opcode::Records,
            response: false,
            request_id: None,
            sender: broker(),
            session: Some(LinkSessionId::from_bytes([6; 16])),
        },
        reader::RecordHeader {
            subscription: subscription(input, generation),
            source: source(),
            first_offset: offset,
        },
        &mut metadata,
        &mut payload,
        DataLimits::default(),
    )
    .unwrap();
    output
        .push_raw(MessageId::from_bytes([5; 16]), b"body")
        .unwrap();
    let header = output.finish().unwrap();
    crate::native_frames::message(broker().as_bytes(), header, &metadata, Bytes::from(payload))
}

fn inbox(readers: &Readers) -> Input {
    readers
        .register(SubscriptionId::new(), Bytes::from_static(b"prefix"))
        .unwrap()
}

#[test]
fn replay_live_and_rejection_capacity_stay_separate_from_retained_aliases() {
    let readers = readers();
    let (mut input, lanes) = readers
        .admission
        .inbox(SubscriptionId::new(), Arc::default())
        .unwrap();
    assert!(
        !input.can_subscribe(),
        "the driver must know the inbox before its records come"
    );
    readers.registry.register(Registration {
        inbox: input.inbox.clone(),
        lanes,
        prefix: Bytes::from_static(b"prefix"),
    });
    select(&input, 1);
    let first = Some(subscription(&input, 1));
    let replay = records(&input, 1, 0);
    let live = publication(0);
    assert!(readers.push(&input, &replay, false));
    assert!(
        !readers.push(&input, &replay, false),
        "one queued replay frame"
    );
    assert!(readers.push(&input, &live, true), "live has its own queue");
    assert!(!readers.push(&input, &live, true), "one queued live frame");
    input.inbox.reject(&live);
    let popped = input.pop(first).unwrap();
    let alias = popped.part_bytes(3).unwrap();
    drop(popped);
    assert!(
        input.can_subscribe(),
        "a retained alias still leaves capacity for a subscription"
    );
    assert!(
        input.pop(first).is_some(),
        "rejection is independent of a full live lane"
    );
    assert!(readers.push(&input, &replay, false));
    input.clear();
    assert!(input.pop(first).is_none());
    assert!(
        readers.push(&input, &replay, false),
        "late replay after a clear"
    );
    assert!(
        input.can_subscribe(),
        "a full old replay lane must allow a replacement subscription"
    );
    select(&input, 2);
    assert!(
        input.pop(Some(subscription(&input, 2))).is_none(),
        "the replacement drops old replay"
    );
    assert!(
        input.publication().is_some(),
        "dropping replay preserves live repair evidence"
    );
    assert_eq!(alias.as_ref(), replay.part_slice(3).unwrap());
}

#[test]
fn replacement_reclaims_stale_replay_backing_but_waits_for_application_aliases() {
    let readers = readers();
    let mut input = inbox(&readers);
    select(&input, 1);
    let live = publication(0);
    let mut aliases = Vec::new();
    for _ in 1..frame_slots(readers.admission.queue) {
        assert!(readers.push(&input, &live, true));
        aliases.push(input.publication().unwrap().part_bytes(3).unwrap());
    }
    assert!(readers.push(&input, &records(&input, 1, 0), false));
    assert!(
        input.can_subscribe(),
        "replacement can reclaim queued replay even with no free frame backing"
    );
    select(&input, 2);
    let current = Some(subscription(&input, 2));
    let fresh = records(&input, 2, 0);
    assert!(
        !readers.push(&input, &fresh, false),
        "stale replay holds the backing"
    );
    assert!(
        input.pop(current).is_none(),
        "the opening cursor drops stale replay"
    );
    assert!(
        readers.push(&input, &fresh, false),
        "old backing was reclaimed"
    );
    aliases.push(input.pop(current).unwrap().part_bytes(3).unwrap());
    assert!(
        !input.can_subscribe(),
        "application aliases still retain every frame permit"
    );
    drop(aliases);
    assert!(input.can_subscribe());
}

#[test]
fn stale_replay_ahead_of_an_opening_generation_is_dropped_not_delivered() {
    let mut config = config();
    config.reader.as_mut().unwrap().queue_messages = 2;
    let readers = Readers::new(&config);
    let mut input = inbox(&readers);
    select(&input, 1);
    assert!(readers.push(&input, &records(&input, 1, 0), false));
    // The cursor replaced the subscription before it read the old frame.
    select(&input, 2);
    let fresh = records(&input, 2, 7);
    assert!(readers.push(&input, &fresh, false));
    let early = input.pop(Some(subscription(&input, 2))).unwrap();
    assert_eq!(early.part_slice(1), fresh.part_slice(1));
    assert_eq!(early.part_slice(2), fresh.part_slice(2));
    assert!(input.pop(Some(subscription(&input, 2))).is_none());
    assert!(readers.push(&input, &records(&input, 2, 8), false));
    assert!(
        input.pop(None).is_none(),
        "with no subscription, all replay is stale"
    );
    assert!(input.pop(Some(subscription(&input, 2))).is_none());
}

#[test]
fn a_rejection_answers_only_the_generation_it_ended() {
    let readers = readers();
    let mut input = inbox(&readers);
    let refusal = publication(0);
    select(&input, 1);
    input.inbox.reject(&refusal);
    select(&input, 2);
    let current = Some(subscription(&input, 2));
    assert!(
        input.pop(current).is_none(),
        "a refusal of the replaced generation is stale"
    );
    input.inbox.reject(&refusal);
    assert!(input.pop(current).is_some());
    assert!(
        !input.inbox.unselect(subscription(&input, 1)),
        "an old UNSUBSCRIBE keeps the replacement"
    );
    assert!(input.inbox.unselect(subscription(&input, 2)));
    assert!(input.inbox.selected().is_none());
    input.inbox.reject(&refusal);
    assert!(
        input.pop(current).is_none(),
        "nothing selected, nothing refused"
    );
}

#[test]
fn publication_fanout_bounds_each_reader_and_charges_retained_aliases() {
    let readers = readers();
    let prefix = Bytes::copy_from_slice(&reader::publication_topic(source()));
    let mut slow = readers
        .register(SubscriptionId::from_bytes([10; 16]), prefix.clone())
        .unwrap();
    let mut healthy = readers
        .register(SubscriptionId::from_bytes([11; 16]), prefix.clone())
        .unwrap();
    assert_eq!(
        readers.registry.prefixes().len(),
        1,
        "shared subscription prefix"
    );
    let broker = NodeId::from_bytes([2; 16]);
    let original = publication(0);
    let mut last = None;
    for offset in 0..4 {
        readers
            .registry
            .publication(broker, &publication(offset), EnvelopeLimits::default());
        readers.registry.announce();
        last = healthy.publication();
        assert!(last.is_some(), "slow inbox cannot gate another reader");
    }
    let held = slow.publication().unwrap();
    assert_eq!(
        held.part_slice(2),
        original.part_slice(2),
        "full inbox drops newer PUB frames"
    );
    assert!(slow.publication().is_none());
    assert!(slow.lost_publication(), "the reader learns of the loss");
    assert!(!slow.lost_publication(), "once");
    assert!(!healthy.lost_publication(), "only the reader without room");
    let last = last.unwrap();
    let alias = last.part_bytes(3).unwrap();
    drop((last, healthy));
    assert!(
        readers
            .register(SubscriptionId::from_bytes([12; 16]), prefix.clone())
            .is_err()
    );
    drop(alias);
    let next = readers
        .register(SubscriptionId::from_bytes([12; 16]), prefix)
        .unwrap();
    drop((held, slow, next));
    assert!(readers.registry.prefixes().is_empty());
}

#[test]
fn publications_that_are_ready_together_wake_their_reader_once() {
    let mut config = config();
    config.reader.as_mut().unwrap().queue_messages = 4;
    let readers = Readers::new(&config);
    let prefix = Bytes::copy_from_slice(&reader::publication_topic(source()));
    let changed = Arc::new(StateSignal::default());
    let mut input = readers
        .install(SubscriptionId::new(), prefix, changed.clone())
        .unwrap();
    let publish = |offset| {
        let message = publication(offset);
        (readers.registry).publication(broker(), &message, EnvelopeLimits::default());
    };
    // The second round shows that the first left nothing behind.
    for round in 0..2 {
        let (woken, seen) = (changed.generation(), input.inbox.generation());
        (0..3).for_each(publish);
        assert_eq!(changed.generation(), woken, "round {round}: not each");
        readers.registry.announce();
        assert_eq!(changed.generation(), woken + 1, "round {round}: once");
        assert!(input.inbox.generation() > seen, "the cursor has input");
        for _ in 0..3 {
            assert!(input.publication().is_some());
        }
        readers.registry.announce();
        assert_eq!(changed.generation(), woken + 1, "nothing new, no wake");
    }
    (0..5).for_each(publish);
    readers.registry.announce();
    assert!(input.lost_publication(), "no room for the last one");
}

#[test]
fn publications_validate_broker_and_prefix_before_copying_opaque_payloads() {
    let readers = readers();
    let prefix = Bytes::copy_from_slice(&reader::publication_topic(source()));
    let mut input = readers
        .register(SubscriptionId::from_bytes([10; 16]), prefix)
        .unwrap();
    let message = publication(0);
    readers.registry.publication(
        NodeId::from_bytes([9; 16]),
        &message,
        EnvelopeLimits::default(),
    );
    assert!(input.publication().is_none());
    let foreign = Message::multipart([
        Bytes::from_static(b"other-prefix"),
        message.part_bytes(1).unwrap(),
        message.part_bytes(2).unwrap(),
        message.part_bytes(3).unwrap(),
    ]);
    readers.registry.publication(
        NodeId::from_bytes([2; 16]),
        &foreign,
        EnvelopeLimits::default(),
    );
    assert!(input.publication().is_none());
    input.lost_publication();
    let small = EnvelopeLimits {
        max_payload_bytes: message.part_slice(3).unwrap().len() - 1,
        ..EnvelopeLimits::default()
    };
    (readers.registry).publication(NodeId::from_bytes([2; 16]), &message, small);
    assert!(input.publication().is_none());
    assert!(
        input.lost_publication(),
        "the reader hears of one that is too large"
    );
    readers.registry.publication(
        NodeId::from_bytes([2; 16]),
        &message,
        EnvelopeLimits::default(),
    );
    let copied = input.publication().unwrap();
    assert_eq!(copied.part_slice(3), message.part_slice(3));
    assert_ne!(
        copied.part_bytes(3).unwrap().as_ptr(),
        message.part_bytes(3).unwrap().as_ptr()
    );
}

#[test]
fn retained_publication_frames_cannot_exceed_one_readers_reserved_storage() {
    let readers = readers();
    let prefix = Bytes::copy_from_slice(&reader::publication_topic(source()));
    let mut slow = readers
        .register(SubscriptionId::from_bytes([10; 16]), prefix.clone())
        .unwrap();
    let mut healthy = readers
        .register(SubscriptionId::from_bytes([11; 16]), prefix)
        .unwrap();
    let broker = NodeId::from_bytes([2; 16]);
    let mut retained = Vec::new();
    for offset in 0..7 {
        readers
            .registry
            .publication(broker, &publication(offset), EnvelopeLimits::default());
        retained.push(slow.publication().unwrap().part_bytes(3).unwrap());
        drop(healthy.publication().unwrap());
    }
    readers
        .registry
        .publication(broker, &publication(7), EnvelopeLimits::default());
    assert!(
        slow.publication().is_none(),
        "retained aliases fill capacity"
    );
    drop(healthy.publication().unwrap());
    drop(retained.pop());
    readers
        .registry
        .publication(broker, &publication(8), EnvelopeLimits::default());
    assert!(
        slow.publication().is_some(),
        "released alias returns capacity"
    );
    assert!(healthy.publication().is_some());
}

#[test]
fn an_accepted_subscription_keeps_its_live_topic_until_the_subscription_ends() {
    let readers = readers();
    let input = inbox(&readers);
    let subscribe = |generation| reader::Subscribe {
        subscription: subscription(&input, generation),
        source: reader::Source {
            authority: ozzy_proto::data::Authority {
                group_id: GroupId::from_bytes([3; 16]),
                config_epoch: 1,
                view: 2,
            },
            partition: PartitionIncarnation::from_bytes([4; 16]),
            owner_epoch: 1,
        },
        start: reader::Start::Offset(0),
    };
    let sent = |request| Sent {
        broker: broker(),
        session: LinkSessionId::from_bytes([6; 16]),
        request: RequestId::from_bytes([request; 16]),
    };
    let subscribed = |generation| reader::Subscribed {
        subscription: subscription(&input, generation),
        source: source(),
        resolved_offset: 0,
        confirmed_end: 0,
    };
    let cancel = |generation, cancel| reader::Unsubscribe {
        selected: subscribed(generation),
        cancel,
    };
    let registry = &readers.registry;
    registry.select(sent(1), &subscribe(1));
    assert!(
        registry.admitted(broker()).is_empty(),
        "a sent SUBSCRIBE admits nothing yet"
    );
    registry.accept(broker(), &subscribed(1), true);
    let topic = Bytes::copy_from_slice(&reader::publication_topic(source()));
    let first = registry.admitted(broker());
    assert_eq!(first.keys().collect::<Vec<_>>(), [&topic]);
    assert!(
        registry.admitted(NodeId::from_bytes([9; 16])).is_empty(),
        "another broker admits nothing"
    );

    // Going live cancels only the replay stream. A later replay keeps the
    // SUBSCRIBE already admitted, unless the reader asks to renew it.
    registry.unselect(&cancel(1, reader::Cancel::Replay));
    assert_eq!(registry.admitted(broker()), first);
    registry.select(sent(2), &subscribe(2));
    registry.accept(broker(), &subscribed(2), false);
    assert_eq!(
        registry.admitted(broker()),
        first,
        "replay renewed the topic"
    );
    registry.accept(broker(), &subscribed(2), true);
    assert!(
        registry.admitted(broker())[&topic] > first[&topic],
        "a renewing acceptance renews the SUBSCRIBE"
    );

    // Closing cancels the subscription and leaves the live topic, also
    // after a replay cancellation.
    registry.unselect(&cancel(2, reader::Cancel::Replay));
    assert!(!registry.admitted(broker()).is_empty());
    registry.unselect(&cancel(2, reader::Cancel::Subscription));
    assert!(registry.admitted(broker()).is_empty());
}

fn page(node: NodeId, reader_pub: &str) -> ozzy_proto::directory::BrokerEndpoint {
    ozzy_proto::directory::BrokerEndpoint {
        node,
        peer: "inproc://reader-inbox-unit".into(),
        reader_pub: reader_pub.into(),
    }
}

#[test]
fn topic_metadata_names_a_brokers_reader_endpoint_once() {
    let publishers = Publishers::new(&config());
    assert_eq!(publishers.get(broker()), None);
    publishers
        .install(&[page(broker(), "inproc://readers")])
        .unwrap();
    let named = publishers
        .get(broker())
        .map(|endpoint| endpoint.to_string());
    assert_eq!(named.as_deref(), Some("inproc://readers"));
    publishers
        .install(&[page(broker(), "inproc://readers")])
        .unwrap();
    assert!(matches!(
        publishers.install(&[page(broker(), "inproc://elsewhere")]),
        Err(BrokerLinkError::Configuration)
    ));
    assert!(matches!(
        publishers.install(&[page(NodeId::from_bytes([9; 16]), "inproc://readers")]),
        Err(BrokerLinkError::Configuration)
    ));
}

#[test]
fn a_configured_reader_endpoint_outlives_what_topic_metadata_names() {
    let mut config = config();
    config.brokers[0].reader_endpoint = Some("inproc://local-readers".parse().unwrap());
    config.validate().unwrap();
    let publishers = Publishers::new(&config);
    let local = |publishers: &Publishers| {
        let endpoint = publishers
            .get(broker())
            .map(|endpoint| endpoint.to_string());
        assert_eq!(endpoint.as_deref(), Some("inproc://local-readers"));
    };
    local(&publishers);
    publishers
        .install(&[page(broker(), "inproc://readers")])
        .unwrap();
    local(&publishers);

    // The reader endpoint is a third socket of the broker.
    for taken in ["inproc://reader-inbox-unit", "inproc://reader-unit-data"] {
        config.brokers[0].reader_endpoint = Some(taken.parse().unwrap());
        assert!(config.validate().is_err(), "{taken}");
    }
}
