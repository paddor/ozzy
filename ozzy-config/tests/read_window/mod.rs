use super::*;
use ozzy_config::{ConfigError, ReadBytes};

const MIB: u64 = 1024 * 1024;

/// Each shard's resolved read window on a host with `memory_bytes`.
fn windows(config: Deployment, memory_bytes: u64) -> Result<Vec<u64>, ConfigError> {
    let mut host = host();
    host.memory_bytes = memory_bytes;
    let plan = config.validate()?.broker_plan("laptop", &host)?;
    Ok(plan.shards.iter().map(|shard| shard.read_bytes).collect())
}

fn two_shards() -> Deployment {
    let mut config = single();
    config.brokers.get_mut("laptop").unwrap().topology.shards = vec![shard(0), shard(1)];
    config
}

fn parsed(value: &str) -> Result<Deployment, ConfigError> {
    Deployment::parse(&format!(
        "{SINGLE}\n[[brokers.laptop.topology.shards]]\nid = 0\ndevice = \"ssd\"\n\
         budget = {{ read_bytes = {value} }}\n"
    ))
}

#[test]
fn automatic_read_windows_split_a_sixteenth_of_host_memory_across_shards() {
    assert_eq!(
        windows(two_shards(), 32 * 1024 * MIB).unwrap(),
        [1024 * MIB, 1024 * MIB]
    );
    assert_eq!(
        windows(two_shards(), 1024 * MIB).unwrap(),
        [64 * MIB, 64 * MIB]
    );
    let mut config = two_shards();
    config.brokers.get_mut("laptop").unwrap().topology.shards[1]
        .budget
        .read_bytes = ReadBytes::Bytes(5 * MIB);
    assert_eq!(
        windows(config, 32 * 1024 * MIB).unwrap(),
        [1024 * MIB, 5 * MIB]
    );
}

#[test]
fn read_bytes_takes_a_nonzero_byte_count_or_auto() {
    let read_bytes = |value| {
        parsed(value).map(|config| {
            config.brokers["laptop"].topology.shards[0]
                .budget
                .read_bytes
        })
    };
    assert_eq!(read_bytes("\"auto\"").unwrap(), ReadBytes::Auto);
    assert_eq!(read_bytes("1048576").unwrap(), ReadBytes::Bytes(MIB));
    assert!(read_bytes("\"most\"").is_err());
    assert!(read_bytes("-1").is_err());
    assert!(parsed("0").unwrap().validate().is_err());
    assert_eq!(windows(parsed("1048576").unwrap(), 1 << 40).unwrap(), [MIB]);
}

#[test]
fn a_numa_placed_read_window_fits_the_room_its_pool_has_left() {
    let mut config = single();
    let topology = &mut config.brokers.get_mut("laptop").unwrap().topology;
    let mut local = shard(0);
    local.affinity = Affinity {
        cpu: Some(10),
        numa_node: Some(1),
    };
    topology.shards.push(local);
    let reserved = QueueBudget::default().reserved_bytes().unwrap();
    topology.memory_pools.push(MemoryPool {
        numa_node: 1,
        bytes: reserved + 100 * MIB,
    });
    assert_eq!(windows(config.clone(), 1 << 40).unwrap(), [100 * MIB]);
    assert_eq!(windows(config.clone(), 1024 * MIB).unwrap(), [64 * MIB]);
    let topology = &mut config.brokers.get_mut("laptop").unwrap().topology;
    topology.memory_pools[0].bytes = reserved;
    assert!(windows(config.clone(), 1 << 40).is_err());
    let topology = &mut config.brokers.get_mut("laptop").unwrap().topology;
    topology.shards[0].budget.read_bytes = ReadBytes::Bytes(MIB);
    assert!(config.validate().is_err());
}
