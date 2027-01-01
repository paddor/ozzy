//! Keys of brokers and administrators, and principals in the catalog.

use super::{SINGLE, single, three};
use ozzy_config::{Admin, CatalogEntry, Deployment};
use ozzy_proto::access::{Password, Principal, PublicKey, ScramKeys};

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
        for (port, broker) in (7000..).step_by(5).zip(config.brokers.values_mut()) {
            let address = |port: u16| format!("zstd+tcp://127.0.0.1:{port}");
            broker.endpoints.peer = address(port);
            broker.endpoints.data_peer = address(port + 1);
            broker.endpoints.reader_pub = address(port + 2);
            broker.endpoints.broker_peer = Some(address(port + 3));
            broker.endpoints.follower_pub = Some(address(port + 4));
        }
    });
}

fn billing() -> Principal {
    Principal {
        name: "billing".into(),
        keys: vec![key(5), key(6)],
        read: vec!["invoices.*".parse().unwrap(), "orders".parse().unwrap()],
        write: vec!["reports".parse().unwrap()],
        observe: true,
        ..Principal::default()
    }
}

/// A principal whose clients only sign in to a gateway.
fn user() -> Principal {
    let password = Password {
        salt: [1; 16],
        iterations: 4096,
        sha256: ScramKeys {
            stored: [2; 32],
            server: [3; 32],
        },
        sha512: ScramKeys {
            stored: [4; 64],
            server: [5; 64],
        },
    };
    Principal {
        name: "billing".into(),
        password: Some(Box::new(password)),
        groups: vec!["Billing-*".parse().unwrap()],
        gateway: true,
        ..Principal::default()
    }
}

/// Principals live in the catalog, so keys alone bring one.
#[test]
fn keys_bring_a_catalog_without_room_for_topics() {
    assert_eq!(three().catalog_class(), None);
    let mut config = keyed();
    let class = config.catalog_class().unwrap();
    assert_eq!((class.max_topics, class.max_partitions), (0, 0));
    assert_eq!(class.sizes(), ozzy_config::CATALOG_SIZES);
    // Its own topic and partition count against the limits.
    let partitions = config
        .topics
        .values()
        .map(|topic| topic.partitions as usize);
    config.limits.max_partitions = partitions.sum();
    let error = config.clone().validate().unwrap_err().to_string();
    assert!(error.contains("limits.max_partitions"), "{error}");
    config.limits.max_partitions += 1;
    config.limits.max_topics = config.topics.len();
    let error = config.clone().validate().unwrap_err().to_string();
    assert!(error.contains("limits.max_topics"), "{error}");
    config.limits.max_topics += 1;
    config.validate().unwrap();

    // A configured class stays as it is.
    let mut config = keyed();
    let configured = ozzy_config::TopicClass {
        max_topics: 3,
        max_partitions: 9,
        ..class
    };
    config.runtime_topics = Some(configured);
    assert_eq!(config.catalog_class(), Some(configured));
}

#[test]
fn a_principal_survives_its_catalog_entry() {
    for entry in [
        CatalogEntry::SetPrincipal {
            principal: billing(),
            replaces: None,
        },
        CatalogEntry::SetPrincipal {
            principal: billing(),
            replaces: Some(41),
        },
        CatalogEntry::SetPrincipal {
            principal: user(),
            replaces: None,
        },
        CatalogEntry::RemovePrincipal {
            name: "billing".into(),
            replaces: 0,
        },
    ] {
        let text = entry.encode().unwrap();
        assert_eq!(CatalogEntry::decode(&text).unwrap(), entry);
        assert!(CatalogEntry::decode(&text.replace("billing", "billinh")).is_err());
    }
    let reset = CatalogEntry::ResetPrincipals {};
    let text = reset.encode().unwrap();
    assert_eq!(CatalogEntry::decode(&text).unwrap(), reset);
}

#[test]
fn an_entry_with_a_malformed_principal_does_not_decode() {
    let changes: [fn(&mut Principal); 3] = [
        |principal| principal.name = "Billing".into(),
        |principal| principal.keys.clear(),
        |principal| principal.keys = vec![key(5), key(5)],
    ];
    for change in changes {
        let mut principal = billing();
        change(&mut principal);
        let entry = CatalogEntry::SetPrincipal {
            principal,
            replaces: None,
        };
        assert!(CatalogEntry::decode(&entry.encode().unwrap()).is_err());
    }
}
