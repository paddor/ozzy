//! Keys of brokers and administrators.

use super::{SINGLE, single, three};
use ozzy_config::{Admin, Deployment};
use ozzy_proto::access::PublicKey;

fn key(byte: u8) -> PublicKey {
    PublicKey::from_bytes([byte; 32]).unwrap()
}

/// Three brokers with keys 1 to 3, and an administrator with key 4.
fn keyed() -> Deployment {
    let mut config = three();
    for (byte, broker) in (1..).zip(config.brokers.values_mut()) {
        broker.public_key = Some(key(byte));
    }
    config
        .admins
        .insert("ops".into(), Admin { keys: vec![key(4)] });
    config
}

#[test]
fn a_document_names_the_keys_of_brokers_and_admins() {
    let (broker, admin) = (key(1), key(2));
    let admins = format!("\n[admins.ops]\nkeys = [\"{admin}\"]\n");
    let toml = SINGLE.replace(
        "[brokers.laptop.endpoints]\n",
        &format!("[brokers.laptop]\npublic_key = \"{broker}\"\n[brokers.laptop.endpoints]\n"),
    );
    let config = Deployment::parse(&format!("{toml}{admins}")).unwrap();
    assert_eq!(config.brokers["laptop"].public_key, Some(broker));
    assert_eq!(config.admins["ops"].keys, [admin]);
    let policy = config.validate().unwrap();
    let policy = policy.deployment().configured_policy().unwrap().unwrap();
    let name = |key: PublicKey| policy.subject(key.node_id([0; 8])).unwrap().to_string();
    assert_eq!(name(broker), "broker laptop");
    assert_eq!(name(admin), "admin ops");

    let short = admins.replace(&admin.to_string(), "short");
    assert!(Deployment::parse(&format!("{toml}{short}")).is_err());
}

#[test]
fn a_deployment_without_keys_trusts_its_network() {
    let config = single();
    assert!(!config.authenticated());
    assert!(config.configured_policy().unwrap().is_none());
}

#[test]
fn every_broker_has_a_key_or_none_has() {
    assert!(keyed().validate().is_ok());
    let refused = |reason: &str, change: fn(&mut Deployment)| {
        let mut config = keyed();
        change(&mut config);
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains(reason), "{reason}: {error}");
    };
    refused("every broker has a public_key", |config| {
        config.brokers.get_mut("a").unwrap().public_key = None;
    });
    refused("admins need a public_key", |config| {
        for broker in config.brokers.values_mut() {
            broker.public_key = None;
        }
    });
    refused("belongs to somebody else", |config| {
        config.brokers.get_mut("a").unwrap().public_key = Some(key(2));
    });
    refused("belongs to somebody else", |config| {
        config.admins.get_mut("ops").unwrap().keys.push(key(1));
    });
    refused("1 to 8 keys", |config| {
        config.admins.get_mut("ops").unwrap().keys.clear();
    });
    refused("names must be lowercase", |config| {
        let admin = config.admins["ops"].clone();
        config.admins.insert("Ops".into(), admin);
    });
    refused("cannot use compressed endpoints", |config| {
        for (port, broker) in (7000..).step_by(3).zip(config.brokers.values_mut()) {
            let address = |port: u16| format!("zstd+tcp://127.0.0.1:{port}");
            broker.endpoints.peer = address(port);
            broker.endpoints.data_peer = address(port + 1);
            broker.endpoints.reader_pub = address(port + 2);
        }
    });
}
