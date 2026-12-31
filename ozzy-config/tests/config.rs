#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

use std::collections::{BTreeMap, BTreeSet};

use ozzy_config::{
    Affinity, Deployment, DeploymentIdentity, DeploymentMode, Endpoints, HostResources, IoBackend,
    MemoryPool, PartitionOverride, QueueBudget, Shard,
};
use uuid::Uuid;

const SINGLE: &str = include_str!("fixtures/single.toml");

mod access;
mod broker_identity;
mod derived;
mod endpoints;
mod expansion;
mod network_limits;
mod read_window;
mod storage_check;

fn single() -> Deployment {
    Deployment::parse(SINGLE).unwrap()
}

fn three() -> Deployment {
    let mut config = single();
    config.cluster.mode = DeploymentMode::Three;
    let broker = config.brokers.remove("laptop").unwrap();
    for name in ["a", "b", "c"] {
        let mut broker = broker.clone();
        broker.endpoints.peer = format!("inproc://{name}-peer");
        broker.endpoints.data_peer = format!("inproc://{name}-data");
        broker.endpoints.reader_pub = format!("inproc://{name}-pub");
        broker.endpoints.broker_peer = Some(format!("inproc://{name}-brokers"));
        broker.endpoints.follower_pub = Some(format!("inproc://{name}-followers"));
        config.brokers.insert(name.to_owned(), broker);
    }
    config
}

fn ids() -> impl FnMut() -> Uuid {
    let mut value = 0;
    move || {
        value += 1;
        Uuid::from_u128(value)
    }
}

fn host() -> HostResources {
    HostResources {
        cpus: [(2, Some(0)), (6, Some(0)), (10, Some(1)), (14, Some(1))].into(),
        memory_nodes: [0, 1].into(),
        memory_bytes: 16 << 30,
        open_files: 1 << 20,
        linux_aio: true,
    }
}

fn shard(id: u32) -> Shard {
    Shard {
        id,
        device: "ssd".to_owned(),
        affinity: Affinity::default(),
        budget: QueueBudget::default(),
    }
}

#[test]
fn minimal_single_broker_has_production_defaults() {
    let validated = single().validate().unwrap();
    let plan = validated.broker_plan("laptop", &host()).unwrap();
    assert_eq!(plan.omq_io_threads, None);
    assert_eq!(plan.owned_omq_io_threads(), 2);
    assert_eq!(plan.omq_ingress, None);
    assert_eq!(plan.omq_egress, None);
    assert_eq!(plan.shards.len(), 1);
    assert_eq!(plan.partitions.len(), 16);
    assert!(plan.partitions.iter().all(|part| part.shard == 0));
    assert_eq!(
        plan.partitions[3].directory.to_str().unwrap(),
        "/var/lib/ozzy/data/topics/orders/partitions/3"
    );
}

#[test]
fn retention_limits_are_optional_positive_and_fit_the_segment_limit() {
    let source =
        format!("{SINGLE}\n[topics.orders.retention]\nmax_age_secs = 60\nmax_bytes = 536870912\n");
    let config = Deployment::parse(&source).unwrap();
    let retention = config.topics["orders"].retention;
    assert_eq!(retention.max_age_secs, Some(60));
    assert_eq!(retention.max_bytes, Some(536_870_912));
    config.validate().unwrap();
    let most = format!("{SINGLE}\n[topics.orders.retention]\nmax_bytes = 60129542144\n");
    Deployment::parse(&most).unwrap().validate().unwrap();
    for invalid in [
        "max_age_secs = 0",
        "max_bytes = 0",
        "max_bytes = 4096",
        // Seven eighths of 256 segments of 256 MiB, plus one byte.
        "max_bytes = 60129542145",
        "max_age_secs = 18446744073709552",
    ] {
        let source = format!("{SINGLE}\n[topics.orders.retention]\n{invalid}\n");
        let result = Deployment::parse(&source).and_then(Deployment::validate);
        assert!(result.is_err(), "accepted {invalid}");
    }
}

#[test]
fn shared_controller_plan_uses_one_lane_per_sparse_shard() {
    let mut config = single();
    let broker = config.brokers.get_mut("laptop").unwrap();
    let mut second = broker.devices["ssd"].clone();
    second.root = "/second/data".into();
    broker.devices.insert("second".into(), second);
    let mut other = shard(91);
    other.device = "second".into();
    broker.topology.shards = vec![other, shard(7)];
    let plan = config
        .validate()
        .unwrap()
        .broker_plan("laptop", &host())
        .unwrap();
    assert_eq!(plan.controllers.len(), 1);
    assert_eq!(plan.controllers[0].shards, [7, 91]);
    assert_eq!(plan.controllers[0].workers.queued_jobs, 256);
    assert_eq!(plan.partitions[0].shard, 7);
    assert_eq!(plan.partitions[1].shard, 91);
}

#[test]
fn controller_shares_cannot_multiply_or_starve_a_shards_budget() {
    for shortage in 0..2 {
        let mut config = single();
        let broker = config.brokers.get_mut("laptop").unwrap();
        broker.topology.shards = vec![shard(3), shard(9)];
        let workers = &mut broker.devices.get_mut("ssd").unwrap().workers;
        match shortage {
            0 => workers.open_handles = 1,
            _ => workers.progress_bytes = 1,
        }
        assert!(
            config
                .validate()
                .unwrap()
                .broker_plan("laptop", &host())
                .is_err()
        );
    }
}

/// A storage job may keep its result while it asks for the next one.
#[test]
fn every_shard_has_two_jobs_of_each_kind_on_its_controller() {
    let mut config = single();
    let broker = config.brokers.get_mut("laptop").unwrap();
    broker.topology.shards = vec![shard(3), shard(9), shard(12)];
    let workers = &mut broker.devices.get_mut("ssd").unwrap().workers;
    (workers.queued_jobs, workers.max_inflight) = (2, 2);
    workers.progress_jobs = 1;
    let plan = config.validate().unwrap().broker_plan("laptop", &host());
    let workers = &plan.unwrap().controllers[0].workers;
    assert_eq!((workers.queued_jobs, workers.progress_jobs), (6, 6));
}

#[test]
fn shard_budget_covers_receive_and_preparation_for_one_maximum_append() {
    let mut config = single();
    let body = config.topics["orders"].max_append_bytes;
    let broker = config.brokers.get_mut("laptop").unwrap();
    broker.topology.shards = vec![shard(0)];
    broker.topology.shards[0].budget.resident_bytes = body * 3;
    assert!(config.clone().validate().is_err());
    config.brokers.get_mut("laptop").unwrap().topology.shards[0]
        .budget
        .resident_bytes = body * 4;
    assert!(config.validate().is_ok());
}

#[test]
fn topic_append_body_cannot_exceed_eight_mib() {
    let mut config = single();
    assert!(config.clone().validate().is_ok());
    config.topics.get_mut("orders").unwrap().max_append_bytes += 1;
    assert!(config.validate().is_err());
}

#[test]
fn dedicated_progress_and_aio_placement_use_distinct_allowed_cpus() {
    let mut config = single();
    let workers = &mut config
        .brokers
        .get_mut("laptop")
        .unwrap()
        .devices
        .get_mut("ssd")
        .unwrap()
        .workers;
    workers.backend = IoBackend::Aio;
    workers.cpus = vec![2, 6];
    workers.progress_cpu = Some(10);
    workers.aio_cpu = Some(14);
    config
        .clone()
        .validate()
        .unwrap()
        .broker_plan("laptop", &host())
        .unwrap();
    for cpu in [2, 10, 15] {
        let mut bad = config.clone();
        bad.brokers
            .get_mut("laptop")
            .unwrap()
            .devices
            .get_mut("ssd")
            .unwrap()
            .workers
            .aio_cpu = Some(cpu);
        assert!(
            bad.validate()
                .unwrap()
                .broker_plan("laptop", &host())
                .is_err()
        );
    }
    config
        .brokers
        .get_mut("laptop")
        .unwrap()
        .devices
        .get_mut("ssd")
        .unwrap()
        .workers
        .backend = IoBackend::Pool;
    assert!(config.validate().is_err());
}

#[test]
fn identity_roundtrip_keeps_numeric_partition_order_and_balanced_initial_leaders() {
    let validated = three().validate().unwrap();
    let identity = validated.initialize(ids()).unwrap();
    assert_eq!(
        DeploymentIdentity::decode(&identity.encode().unwrap()).unwrap(),
        identity
    );
    let members: Vec<_> = identity.brokers.values().copied().collect();
    let partitions = &identity.topics["orders"].partitions;
    for (i, part) in partitions.iter().enumerate() {
        assert_eq!(part.partition as usize, i);
        assert_eq!(part.members[0], members[i % 3]);
        assert_eq!(
            part.members.iter().copied().collect::<BTreeSet<_>>(),
            members.iter().copied().collect()
        );
    }
    let unique: BTreeSet<_> = partitions
        .iter()
        .flat_map(|p| [p.group, p.incarnation])
        .collect();
    assert_eq!(unique.len(), 32);
}

#[test]
fn identity_checksum_covers_every_record_byte() {
    let identity = three().validate().unwrap().initialize(ids()).unwrap();
    let encoded = identity.encode().unwrap();
    for offset in 0..encoded.len() {
        let mut damaged = encoded.as_bytes().to_vec();
        damaged[offset] ^= 1;
        let damaged = String::from_utf8(damaged).unwrap();
        assert!(
            DeploymentIdentity::decode(&damaged).is_err(),
            "byte {offset}"
        );
    }
    assert!(DeploymentIdentity::decode(&format!("{encoded}\n")).is_err());
}

#[test]
fn shard_counts_and_ids_may_differ_without_changing_shared_identity() {
    let original = three().validate().unwrap();
    let identity = original.initialize(ids()).unwrap();
    let mut changed = three();
    changed.brokers.get_mut("b").unwrap().topology.shards = vec![shard(20), shard(4)];
    changed.brokers.get_mut("c").unwrap().topology.shards = vec![shard(9), shard(1), shard(5)];
    let changed = changed.validate().unwrap();
    changed.check_identity(&identity).unwrap();
    assert_eq!(changed.initialize(ids()).unwrap(), identity);
    for (name, expected) in [("a", vec![0]), ("b", vec![4, 20]), ("c", vec![1, 5, 9])] {
        let plan = changed.broker_plan(name, &host()).unwrap();
        for (i, part) in plan.partitions.iter().enumerate() {
            assert_eq!(part.shard, expected[i % expected.len()]);
        }
    }
}

#[test]
fn default_distribution_spans_topics_and_explicit_override_is_local() {
    let mut config = single();
    let mut topic = config.topics["orders"].clone();
    topic.partitions = 1;
    config.topics.insert("audit".to_owned(), topic);
    let topology = &mut config.brokers.get_mut("laptop").unwrap().topology;
    topology.shards = vec![shard(0), shard(1)];
    topology.partitions.push(PartitionOverride {
        topic: "orders".to_owned(),
        partition: 3,
        shard: 1,
    });
    let plan = config
        .validate()
        .unwrap()
        .broker_plan("laptop", &host())
        .unwrap();
    assert_eq!(plan.partitions[0].topic, "audit");
    assert_eq!(plan.partitions[1].shard, 1);
    assert_eq!(plan.partitions[4].shard, 1);
}

#[test]
fn no_incidental_256_partition_limit() {
    let mut config = single();
    config.topics.get_mut("orders").unwrap().partitions = 1024;
    let validated = config.validate().unwrap();
    assert_eq!(
        validated
            .broker_plan("laptop", &host())
            .unwrap()
            .partitions
            .len(),
        1024
    );
}

#[test]
fn a_topic_has_no_more_partitions_than_a_group_can_plan() {
    let validate = |partitions, max_append_bytes| {
        let mut config = single();
        let topic = config.topics.get_mut("orders").unwrap();
        topic.partitions = partitions;
        topic.max_append_bytes = max_append_bytes;
        config
            .validate()
            .map(drop)
            .map_err(|error| error.to_string())
    };
    assert_eq!(validate(1024, 8 << 20), Ok(()));
    let refused = validate(1025, 8 << 20).unwrap_err();
    assert!(refused.contains("topics.orders.partitions"), "{refused}");
    assert!(refused.contains("at most 1024 partitions"), "{refused}");
    // The plan of a group names every partition within one append.
    let fits = ozzy_proto::group::max_partitions(64 << 10);
    assert!(ozzy_proto::group::plan_bytes(1, fits) <= 64 << 10);
    assert!(ozzy_proto::group::plan_bytes(1, fits + 1) > 64 << 10);
    let fits = u32::try_from(fits).unwrap();
    assert_eq!(validate(fits, 64 << 10), Ok(()));
    assert!(validate(fits + 1, 64 << 10).is_err());
}

#[test]
fn explicit_ids_are_constraints_and_generation_must_be_unique_nonzero() {
    let mut config = single();
    config.cluster.id = Some(Uuid::from_u128(1000));
    let validated = config.validate().unwrap();
    assert_eq!(
        validated.initialize(ids()).unwrap().cluster,
        Uuid::from_u128(1000)
    );
    assert!(validated.initialize(Uuid::nil).is_err());
    assert!(validated.initialize(|| Uuid::from_u128(42)).is_err());
}

#[test]
fn restart_rejects_changed_immutable_metadata_but_not_worker_settings() {
    let original = three().validate().unwrap().initialize(ids()).unwrap();
    for change in 0..5 {
        let mut config = three();
        match change {
            0 => config.cluster.id = Some(Uuid::from_u128(9999)),
            1 => config.topics.get_mut("orders").unwrap().partitions = 17,
            2 => config.topics.get_mut("orders").unwrap().partitioner_seed = 99,
            3 => config.brokers.get_mut("b").unwrap().id = Some(Uuid::from_u128(9999)),
            4 => config.topics.get_mut("orders").unwrap().id = Some(Uuid::from_u128(9999)),
            _ => unreachable!(),
        }
        assert!(
            config
                .validate()
                .unwrap()
                .check_identity(&original)
                .is_err()
        );
    }
    let mut config = three();
    config.brokers.get_mut("b").unwrap().topology.omq.io_threads = Some(2);
    config
        .validate()
        .unwrap()
        .check_identity(&original)
        .unwrap();
}

#[test]
fn persisted_identity_rejects_wrong_order_reused_ids_and_unknown_algorithm() {
    let validated = three().validate().unwrap();
    let original = validated.initialize(ids()).unwrap();
    for change in 0..13 {
        let mut identity = original.clone();
        let topic = identity.topics.get_mut("orders").unwrap();
        match change {
            0 => topic.partitions.swap(0, 1),
            1 => topic.partitions[0].members.swap(0, 1),
            2 => topic.partitions[0].group = topic.id,
            3 => topic.partitions[0].incarnation = Uuid::nil(),
            4 => topic.partitioner = "default-hasher".to_owned(),
            5 => {
                identity.brokers.remove("a");
            }
            6 => {
                topic.partitions.pop();
            }
            7 => topic.partitions[0].config_epoch = 0,
            8 => topic.partitions[0].config_epoch = 2,
            9 => {
                identity.principals.remove("a");
            }
            10 => {
                identity.principals.insert("a".into(), [0; 32]);
            }
            11 => {
                identity
                    .principals
                    .insert("b".into(), identity.principals["a"]);
            }
            12 => {
                identity.principals.insert("unknown".into(), [4; 32]);
            }
            _ => unreachable!(),
        }
        assert!(validated.check_identity(&identity).is_err());
    }
}

#[test]
fn clock_tolerance_defaults_to_one_second_and_must_be_positive() {
    assert_eq!(single().cluster.max_clock_offset_millis, 1000);
    let mut deployment = single();
    deployment.cluster.max_clock_offset_millis = 250;
    assert!(deployment.validate().is_ok());
    let mut deployment = single();
    deployment.cluster.max_clock_offset_millis = 0;
    assert!(deployment.validate().is_err());
}

#[test]
fn parse_rejects_unknown_fields_including_unsupported_omq_affinity() {
    for suffix in [
        "\n[brokers.laptop.topology.omq]\nio_threads = 2\ncpu = 2\n",
        "\n[brokers.laptop.topology.dispatcher]\ncpus = [2]\n",
        "\n[brokers.laptop.devices.ssd.workers]\nbackend = 'io-uring'\n",
        "\n[limits]\nmax_partitons = 16\n",
    ] {
        assert!(Deployment::parse(&format!("{SINGLE}{suffix}")).is_err());
    }
}

#[test]
fn membership_must_match_the_cluster_mode() {
    let mut config = single();
    config.cluster.mode = DeploymentMode::Three;
    assert!(config.validate().is_err());
    let mut config = three();
    config.cluster.mode = DeploymentMode::Single;
    assert!(config.validate().is_err());
    assert!(
        Deployment::parse(&format!("{SINGLE}confirmation = \"local-durable\"\n")).is_err(),
        "topics no longer take a confirmation key"
    );
}

/// Without them the brokers cannot replicate, which only a start would tell.
#[test]
fn three_brokers_need_endpoints_for_each_other() {
    assert!(three().validate().is_ok());
    for clear in [
        |endpoints: &mut Endpoints| endpoints.broker_peer = None,
        |endpoints: &mut Endpoints| endpoints.follower_pub = None,
    ] {
        let mut config = three();
        clear(&mut config.brokers.get_mut("b").unwrap().endpoints);
        let refused = config.validate().unwrap_err().to_string();
        assert!(
            refused.contains("broker_peer and follower_pub"),
            "{refused}"
        );
    }
}

#[test]
fn aggregate_limits_apply_before_provisioning() {
    for change in 0..5 {
        let mut config = single();
        match change {
            0 => config.limits.max_topics = 0,
            1 => config.limits.max_partitions = 15,
            2 => config.topics.get_mut("orders").unwrap().partitions = 0,
            3 => config.topics.get_mut("orders").unwrap().max_append_bytes = u64::MAX,
            4 => {
                config.topics.clear();
            }
            _ => unreachable!(),
        }
        assert!(config.validate().is_err());
    }
}

#[test]
fn unsafe_topic_names_and_storage_paths_are_rejected() {
    for name in ["..", "a/b", "Orders", "a\\b", "", ".hidden", "a\0b"] {
        let mut config = single();
        let topic = config.topics.remove("orders").unwrap();
        config.topics.insert(name.to_owned(), topic);
        assert!(config.validate().is_err(), "{name:?}");
    }
    for path in [
        "/",
        "relative",
        "/var/../data",
        "/var/./data",
        "/var//data",
        "",
    ] {
        let mut config = single();
        config
            .brokers
            .get_mut("laptop")
            .unwrap()
            .devices
            .get_mut("ssd")
            .unwrap()
            .root = path.into();
        assert!(config.validate().is_err(), "{path:?}");
    }
}

#[test]
fn device_roots_cannot_overlap_and_shared_controllers_agree() {
    for root in [
        "/var/lib/ozzy/data",
        "/var/lib/ozzy",
        "/var/lib/ozzy/data/nested",
    ] {
        let mut config = single();
        let broker = config.brokers.get_mut("laptop").unwrap();
        let mut device = broker.devices["ssd"].clone();
        device.root = root.into();
        broker.devices.insert("other".to_owned(), device);
        broker.topology.shards = vec![shard(0)];
        assert!(config.validate().is_err());
    }
    let mut config = single();
    let broker = config.brokers.get_mut("laptop").unwrap();
    let mut other = broker.devices["ssd"].clone();
    other.root = "/other-device/data".into();
    other.workers.write_threads = 3;
    broker.devices.insert("other".to_owned(), other);
    broker.topology.shards = vec![shard(0)];
    assert!(config.validate().is_err());
}

#[test]
fn unavailable_affinity_is_rejected_only_for_selected_broker() {
    let mut config = three();
    config.brokers.get_mut("b").unwrap().topology.dispatcher.cpu = Some(255);
    let validated = config.validate().unwrap();
    validated.broker_plan("a", &host()).unwrap();
    assert!(validated.broker_plan("b", &host()).is_err());
    assert!(validated.broker_plan("missing", &host()).is_err());
}

#[test]
fn explicit_numa_placement_requires_local_cpu_memory_and_sufficient_pool() {
    let mut config = single();
    let topology = &mut config.brokers.get_mut("laptop").unwrap().topology;
    let mut local = shard(0);
    local.affinity = Affinity {
        cpu: Some(10),
        numa_node: Some(1),
    };
    topology.shards.push(local);
    topology.memory_pools.push(MemoryPool {
        numa_node: 1,
        bytes: 512 * 1024 * 1024,
    });
    let validated = config.clone().validate().unwrap();
    validated.broker_plan("laptop", &host()).unwrap();
    let mut restricted = host();
    restricted.memory_nodes.remove(&1);
    assert!(validated.broker_plan("laptop", &restricted).is_err());
    let mut unknown = host();
    unknown.cpus.insert(10, None);
    assert!(validated.broker_plan("laptop", &unknown).is_err());
    config
        .brokers
        .get_mut("laptop")
        .unwrap()
        .topology
        .memory_pools[0]
        .bytes = 1;
    assert!(config.validate().is_err());
}

#[test]
fn two_threads_cannot_claim_the_same_explicit_cpu() {
    let mut config = single();
    let topology = &mut config.brokers.get_mut("laptop").unwrap().topology;
    topology.dispatcher.cpu = Some(2);
    let mut local = shard(0);
    local.affinity.cpu = Some(2);
    topology.shards.push(local);
    assert!(
        config
            .validate()
            .unwrap()
            .broker_plan("laptop", &host())
            .is_err()
    );
}

#[test]
fn unsupported_aio_does_not_silently_fall_back() {
    let mut config = single();
    config
        .brokers
        .get_mut("laptop")
        .unwrap()
        .devices
        .get_mut("ssd")
        .unwrap()
        .workers
        .backend = IoBackend::Aio;
    let mut non_linux = host();
    non_linux.linux_aio = false;
    assert!(
        config
            .validate()
            .unwrap()
            .broker_plan("laptop", &non_linux)
            .is_err()
    );
}

/// A broker that runs out of open files stops, so its limits must fit.
#[test]
fn a_process_that_may_open_too_few_files_is_refused() {
    let mut config = single();
    config.limits.max_clients = 100;
    let laptop = config.brokers.get_mut("laptop").unwrap();
    laptop.devices.get_mut("ssd").unwrap().workers.open_handles = 1000;
    // Each partition holds its lock.
    let locks: u64 = config
        .topics
        .values()
        .map(|t| u64::from(t.partitions))
        .sum();
    assert!(locks > 0);
    let config = config.validate().unwrap();
    let plan = |open_files| {
        let host = HostResources {
            open_files,
            ..host()
        };
        config.broker_plan("laptop", &host).map(|_| ())
    };
    plan(1656 + locks).unwrap();
    let error = plan(1655 + locks).unwrap_err().to_string();
    assert!(
        error.contains(&format!("{} open files", 1656 + locks)),
        "{error}"
    );
    assert!(error.contains("LimitNOFILE"), "{error}");
}

#[test]
fn endpoint_collisions_and_non_connectable_addresses_are_rejected() {
    for endpoint in [
        "tcp://0.0.0.0:7100",
        "tcp://127.0.0.1:0",
        "tcp://*:7100",
        "inproc://",
        "ipc://relative",
        "tcp://host:99999",
        "tcp://host: 1",
        "lz4+tcp://127.0.0.1:0",
        "zstd+tcp://127.0.0.1:0",
        "lz4+tcp://*:7100",
        "zstd+tcp://*:7100",
    ] {
        let mut config = single();
        config.brokers.get_mut("laptop").unwrap().endpoints.peer = endpoint.to_owned();
        assert!(config.validate().is_err(), "{endpoint}");
    }
    let mut config = three();
    let peer = config.brokers["a"].endpoints.peer.clone();
    config.brokers.get_mut("b").unwrap().endpoints.broker_peer = Some(peer);
    assert!(config.clone().validate().is_err());
    let endpoints = &mut config.brokers.get_mut("b").unwrap().endpoints;
    endpoints.broker_peer = Some("inproc://b-brokers".into());
    config.validate().unwrap();
}

#[test]
fn compressed_endpoints_validate_like_tcp_and_cannot_mix_with_plain_transports() {
    for scheme in ["lz4+tcp", "zstd+tcp"] {
        let mut config = three();
        for (index, broker) in config.brokers.values_mut().enumerate() {
            let endpoints = &mut broker.endpoints;
            let port = 7200 + 10 * index;
            endpoints.peer = format!("{scheme}://127.0.0.1:{port}");
            endpoints.data_peer = format!("{scheme}://127.0.0.1:{}", port + 1);
            endpoints.reader_pub = format!("{scheme}://127.0.0.1:{}", port + 2);
            endpoints.follower_pub = Some(format!("{scheme}://127.0.0.1:{}", port + 3));
            endpoints.broker_peer = Some(format!("{scheme}://127.0.0.1:{}", port + 4));
        }
        let mut mixed = config.clone();
        let mut admin = config.clone();
        config.validate().unwrap();
        admin.brokers.get_mut("a").unwrap().endpoints.admin = Some("ipc://@ozzy-admin-a".into());
        admin.validate().unwrap();
        let endpoints = &mut mixed.brokers.get_mut("a").unwrap().endpoints;
        endpoints.reader_pub = endpoints
            .reader_pub
            .replacen(&format!("{scheme}://"), "tcp://", 1);
        assert!(mixed.validate().is_err());
    }
}

#[test]
fn admin_endpoints_are_unique_and_leave_the_host_only_with_keys() {
    let key = ozzy_proto::access::PublicKey::from_bytes([1; 32]).unwrap();
    // Whether each is valid without and with keys.
    for (endpoint, open, keyed) in [
        ("ipc://@ozzy-admin", true, true),
        ("ipc:///run/ozzy/admin.sock", true, true),
        ("inproc://ozzy-admin", true, true),
        ("tcp://127.0.0.1:7900", false, true),
        ("tcp://127.0.0.1:0", false, false),
        ("tcp://0.0.0.0:7900", false, false),
        ("lz4+tcp://127.0.0.1:7900", false, false),
        ("ipc://@", false, false),
    ] {
        let mut config = single();
        config.brokers.get_mut("laptop").unwrap().endpoints.admin = Some(endpoint.to_owned());
        assert_eq!(config.clone().validate().is_ok(), open, "{endpoint}");
        config.brokers.get_mut("laptop").unwrap().public_key = Some(key);
        assert_eq!(config.validate().is_ok(), keyed, "{endpoint} with keys");
    }
    let mut config = three();
    for name in ["a", "b"] {
        config.brokers.get_mut(name).unwrap().endpoints.admin = Some("ipc://@ozzy-admin".into());
    }
    assert!(config.validate().is_err());
    let mut config = single();
    let broker = config.brokers.get_mut("laptop").unwrap();
    broker.endpoints.admin = Some(broker.endpoints.peer.clone());
    assert!(config.validate().is_err());
}

#[test]
fn known_identity_constraints_cannot_alias_across_entity_types() {
    let mut config = single();
    config.cluster.id = Some(Uuid::from_u128(42));
    config.topics.get_mut("orders").unwrap().id = config.cluster.id;
    assert!(config.validate().is_err());
}

#[test]
fn placement_overrides_cannot_target_unknown_shards_or_duplicate_partitions() {
    for change in 0..3 {
        let mut config = single();
        let topology = &mut config.brokers.get_mut("laptop").unwrap().topology;
        let mut placement = PartitionOverride {
            topic: "orders".to_owned(),
            partition: 0,
            shard: 0,
        };
        match change {
            0 => placement.partition = 16,
            1 => placement.shard = 20,
            2 => topology.partitions.push(placement.clone()),
            _ => unreachable!(),
        }
        topology.partitions.push(placement);
        assert!(config.validate().is_err());
    }
}

#[test]
fn no_empty_cpu_set_or_zero_admission_budgets() {
    let mut empty = host();
    empty.cpus = BTreeMap::new();
    assert!(
        single()
            .validate()
            .unwrap()
            .broker_plan("laptop", &empty)
            .is_err()
    );
    let mut config = single();
    let mut local = shard(0);
    local.budget.control_slots = 0;
    config
        .brokers
        .get_mut("laptop")
        .unwrap()
        .topology
        .shards
        .push(local);
    assert!(config.validate().is_err());
}
