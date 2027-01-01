use super::*;

/// The single deployment's broker `laptop` with two more beside it.
fn expanded() -> Deployment {
    let mut config = single();
    config.cluster.mode = DeploymentMode::Three;
    config.cluster.expanded_from = Some("laptop".to_owned());
    let laptop = config.brokers["laptop"].clone();
    for name in ["b", "c"] {
        let mut broker = laptop.clone();
        broker.endpoints.peer = format!("inproc://{name}-peer");
        broker.endpoints.data_peer = format!("inproc://{name}-data");
        broker.endpoints.reader_pub = format!("inproc://{name}-pub");
        config.brokers.insert(name.to_owned(), broker);
    }
    for (name, broker) in &mut config.brokers {
        broker.endpoints.broker_peer = Some(format!("inproc://{name}-brokers"));
        broker.endpoints.follower_pub = Some(format!("inproc://{name}-followers"));
    }
    config
}

fn later_ids() -> impl FnMut() -> Uuid {
    let mut value = 1000;
    move || {
        value += 1;
        Uuid::from_u128(value)
    }
}

#[test]
fn an_expansion_keeps_every_id_of_the_single_broker() {
    let alone = single().validate().unwrap().initialize(ids()).unwrap();
    let deployment = expanded().validate().unwrap();
    let identity = deployment.expand_identity(&alone, later_ids()).unwrap();
    deployment.check_identity(&identity).unwrap();
    assert_eq!(identity.mode, DeploymentMode::Three);
    assert_eq!(identity.cluster, alone.cluster);
    assert_eq!(identity.brokers["laptop"], alone.brokers["laptop"]);
    assert_eq!(identity.principals["laptop"], alone.principals["laptop"]);
    assert_eq!(identity.expanded_from, Some(alone.brokers["laptop"]));
    assert_eq!(identity.brokers.len(), 3);
    for (name, topic) in &identity.topics {
        let old = &alone.topics[name];
        assert_eq!(topic.id, old.id);
        for (partition, before) in topic.partitions.iter().zip(&old.partitions) {
            assert_eq!(partition.group, before.group);
            assert_eq!(partition.incarnation, before.incarnation);
            assert_eq!(partition.config_epoch, before.config_epoch);
            assert_eq!(partition.members.len(), 3);
        }
    }
    // Members rotate as `init` rotates them, so the source sits at every
    // position across partitions.
    let firsts: BTreeSet<_> = identity
        .topics
        .values()
        .flat_map(|topic| &topic.partitions)
        .map(|partition| partition.members[0])
        .collect();
    assert_eq!(firsts.len(), 3);
}

#[test]
fn an_expansion_refuses_changed_topics_and_other_sources() {
    let alone = single().validate().unwrap().initialize(ids()).unwrap();
    let mut seeded = expanded();
    seeded.topics.get_mut("orders").unwrap().partitioner_seed += 1;
    let error = seeded
        .validate()
        .unwrap()
        .expand_identity(&alone, later_ids())
        .unwrap_err();
    assert!(error.to_string().contains("hash seed"), "{error}");

    let mut grown = expanded();
    grown.topics.get_mut("orders").unwrap().partitions += 1;
    let error = grown
        .validate()
        .unwrap()
        .expand_identity(&alone, later_ids())
        .unwrap_err();
    assert!(error.to_string().contains("partition counts"), "{error}");

    let mut other = expanded();
    other.cluster.expanded_from = Some("b".to_owned());
    let error = other
        .validate()
        .unwrap()
        .expand_identity(&alone, later_ids())
        .unwrap_err();
    assert!(error.to_string().contains("source"), "{error}");

    let identity = expanded()
        .validate()
        .unwrap()
        .expand_identity(&alone, later_ids())
        .unwrap();
    let error = expanded()
        .validate()
        .unwrap()
        .expand_identity(&identity, later_ids())
        .unwrap_err();
    assert!(error.to_string().contains("single identity"), "{error}");
    let mut forgotten = expanded();
    forgotten.cluster.expanded_from = None;
    let error = forgotten
        .validate()
        .unwrap()
        .check_identity(&identity)
        .unwrap_err();
    assert!(error.to_string().contains("expansion"), "{error}");
}

#[test]
fn only_a_broker_of_three_is_a_source() {
    let mut unknown = expanded();
    unknown.cluster.expanded_from = Some("d".to_owned());
    let error = unknown.validate().unwrap_err();
    assert!(error.to_string().contains("expanded_from"), "{error}");

    let mut alone = single();
    alone.cluster.expanded_from = Some("laptop".to_owned());
    let error = alone.validate().unwrap_err();
    assert!(error.to_string().contains("expanded_from"), "{error}");
}

#[test]
fn a_derived_expansion_matches_the_derived_single_identity() {
    let mut alone = single();
    alone.cluster.id = Some(Uuid::from_u128(7));
    let alone = alone.validate().unwrap().derive_identity().unwrap();
    let mut three = expanded();
    three.cluster.id = Some(Uuid::from_u128(7));
    let three = three.validate().unwrap();
    let derived = three.derive_identity().unwrap();
    assert_eq!(derived.brokers["laptop"], alone.brokers["laptop"]);
    assert_eq!(derived.principals["laptop"], alone.principals["laptop"]);
    assert_eq!(derived.topics["orders"].id, alone.topics["orders"].id);
    assert_eq!(derived.expanded_from, Some(alone.brokers["laptop"]));
    for (derived, alone) in derived.topics["orders"]
        .partitions
        .iter()
        .zip(&alone.topics["orders"].partitions)
    {
        assert_eq!(derived.group, alone.group);
        assert_eq!(derived.incarnation, alone.incarnation);
    }
    // A copied identity of the same brokers expands to the derived one.
    let mut fixed = expanded();
    fixed.cluster.id = Some(Uuid::from_u128(7));
    for name in ["b", "c"] {
        fixed.brokers.get_mut(name).unwrap().id = Some(derived.brokers[name]);
    }
    let fixed = fixed.validate().unwrap();
    let copied = fixed.expand_identity(&alone, later_ids()).unwrap();
    assert_eq!(copied.topics, derived.topics);
    assert_eq!(copied.brokers, derived.brokers);
}
