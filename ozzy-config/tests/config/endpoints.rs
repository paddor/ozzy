//! Local endpoints for clients on a broker's host, and Kafka listeners.

use super::{single, three};
use ozzy_config::{Deployment, LocalEndpoints};

fn local(scheme: &str, name: &str) -> LocalEndpoints {
    LocalEndpoints {
        peer: format!("{scheme}{name}-peer"),
        data_peer: format!("{scheme}{name}-data"),
        reader_pub: format!("{scheme}{name}-readers"),
    }
}

/// A single broker whose three main endpoints use `scheme`.
fn single_on(scheme: &str) -> Deployment {
    let mut config = single();
    let endpoints = &mut config.brokers.get_mut("laptop").unwrap().endpoints;
    let address = |port: u16| match scheme {
        "inproc://" => format!("inproc://main-{port}"),
        "ipc://" => format!("ipc:///run/ozzy/main-{port}"),
        scheme => format!("{scheme}127.0.0.1:{port}"),
    };
    endpoints.peer = address(7100);
    endpoints.data_peer = address(7101);
    endpoints.reader_pub = address(7102);
    config
}

#[test]
fn local_endpoints_parse_from_their_own_table() {
    let config = Deployment::parse(
        r#"
[cluster]
mode = "single"

[brokers.laptop.endpoints]
peer = "tcp://127.0.0.1:7100"
data_peer = "tcp://127.0.0.1:7103"
reader_pub = "tcp://127.0.0.1:7101"

[brokers.laptop.endpoints.local]
peer = "ipc:///run/ozzy/peer"
data_peer = "ipc:///run/ozzy/data"
reader_pub = "ipc://@ozzy-readers"

[brokers.laptop.devices.ssd]
root = "/var/lib/ozzy/data"
controller = "pool"

[topics.orders]
"#,
    )
    .unwrap();
    let validated = config.validate().unwrap();
    let endpoints = &validated.deployment().brokers["laptop"].endpoints;
    let local = endpoints.local.as_ref().unwrap();
    assert_eq!(local.peer, "ipc:///run/ozzy/peer");
    assert_eq!(local.reader_pub, "ipc://@ozzy-readers");
    assert_eq!(endpoints.kafka_address(), None);
}

#[test]
fn local_endpoints_share_the_buffer_profile_of_the_main_endpoints() {
    for (main, beside, valid) in [
        ("tcp://", "ipc:///run/ozzy/", true),
        ("ipc://", "ipc:///run/ozzy/", true),
        ("inproc://", "inproc://", true),
        // A local client gains nothing from TCP.
        ("tcp://", "tcp://127.0.0.1:1", false),
        ("tcp://", "inproc://", false),
        ("inproc://", "ipc:///run/ozzy/", false),
        ("lz4+tcp://", "ipc:///run/ozzy/", false),
        ("zstd+tcp://", "ipc:///run/ozzy/", false),
    ] {
        let mut config = single_on(main);
        config.brokers.get_mut("laptop").unwrap().endpoints.local = Some(local(beside, "local"));
        assert_eq!(config.validate().is_ok(), valid, "{main} with {beside}");
    }
}

#[test]
fn local_endpoints_are_valid_and_unique_in_the_deployment() {
    let set = |config: &mut Deployment, name: &str, local: LocalEndpoints| {
        config.brokers.get_mut(name).unwrap().endpoints.local = Some(local);
    };
    let mut config = three();
    set(&mut config, "a", local("inproc://", "beside-a"));
    set(&mut config, "b", local("inproc://", "beside-b"));
    config.clone().validate().unwrap();

    // Two brokers cannot share one, and neither can two sockets.
    set(&mut config, "b", local("inproc://", "beside-a"));
    assert!(config.validate().is_err());
    let mut config = three();
    let mut twice = local("inproc://", "beside-a");
    twice.data_peer.clone_from(&twice.peer);
    set(&mut config, "a", twice);
    assert!(config.validate().is_err());

    // Nor may one repeat a main endpoint, or be empty.
    let mut config = three();
    let mut main = local("inproc://", "beside-a");
    main.reader_pub
        .clone_from(&config.brokers["c"].endpoints.reader_pub);
    set(&mut config, "a", main);
    assert!(config.validate().is_err());
    let mut config = three();
    set(&mut config, "a", local("inproc://", ""));
    config
        .brokers
        .get_mut("a")
        .unwrap()
        .endpoints
        .local
        .as_mut()
        .unwrap()
        .peer = "inproc://".into();
    assert!(config.validate().is_err());
}

#[test]
fn kafka_listeners_are_plain_tcp_with_an_address_clients_can_reach() {
    for (listener, advertised, valid) in [
        ("tcp://127.0.0.1:9092", None, true),
        ("tcp://broker.example:9092", None, true),
        (
            "tcp://0.0.0.0:9092",
            Some("tcp://broker.example:9092"),
            true,
        ),
        ("tcp://[::]:9092", Some("tcp://10.0.0.7:9092"), true),
        (
            "tcp://10.0.0.7:9092",
            Some("tcp://broker.example:19092"),
            true,
        ),
        // A wildcard listener says nothing a client could connect to.
        ("tcp://0.0.0.0:9092", None, false),
        ("tcp://0.0.0.0:9092", Some("tcp://0.0.0.0:9092"), false),
        ("tcp://0.0.0.0:0", Some("tcp://broker.example:9092"), false),
        ("tcp://127.0.0.1:0", None, false),
        ("ipc:///run/ozzy/kafka", None, false),
        ("lz4+tcp://127.0.0.1:9092", None, false),
        ("127.0.0.1:9092", None, false),
        ("tcp://127.0.0.1:9092", Some("broker.example:9092"), false),
    ] {
        let mut config = single();
        let endpoints = &mut config.brokers.get_mut("laptop").unwrap().endpoints;
        endpoints.kafka = Some(listener.to_owned());
        endpoints.kafka_advertised = advertised.map(str::to_owned);
        let reached = advertised.unwrap_or(listener);
        match config.validate() {
            Ok(validated) => {
                assert!(valid, "accepted {listener} {advertised:?}");
                let endpoints = &validated.deployment().brokers["laptop"].endpoints;
                assert_eq!(endpoints.kafka_address(), Some(reached));
            }
            Err(error) => assert!(!valid, "{listener} {advertised:?}: {error}"),
        }
    }
    let mut config = single();
    let endpoints = &mut config.brokers.get_mut("laptop").unwrap().endpoints;
    endpoints.kafka_advertised = Some("tcp://broker.example:9092".into());
    assert!(config.validate().is_err(), "advertised without a listener");
}

#[test]
fn every_broker_has_a_kafka_listener_or_none_and_each_its_own_address() {
    let listen = |config: &mut Deployment, name: &str, listener: &str, advertised: Option<&str>| {
        let endpoints = &mut config.brokers.get_mut(name).unwrap().endpoints;
        endpoints.kafka = Some(listener.to_owned());
        endpoints.kafka_advertised = advertised.map(str::to_owned);
    };
    let mut config = three();
    listen(&mut config, "a", "tcp://10.0.0.1:9092", None);
    assert!(config.clone().validate().is_err(), "one of three");
    listen(&mut config, "b", "tcp://10.0.0.2:9092", None);
    listen(&mut config, "c", "tcp://10.0.0.3:9092", None);
    config.clone().validate().unwrap();

    // Brokers on three hosts may bind the same wildcard address.
    for (name, host) in [("a", "a.example"), ("b", "b.example"), ("c", "c.example")] {
        let advertised = format!("tcp://{host}:9092");
        listen(&mut config, name, "tcp://0.0.0.0:9092", Some(&advertised));
    }
    config.clone().validate().unwrap();
    listen(
        &mut config,
        "c",
        "tcp://0.0.0.0:9092",
        Some("tcp://a.example:9092"),
    );
    assert!(config.validate().is_err(), "two gateways at one address");
}

#[test]
fn kafka_listeners_stay_plain_beside_compressed_endpoints() {
    let mut config = three();
    for (index, broker) in config.brokers.values_mut().enumerate() {
        let endpoints = &mut broker.endpoints;
        let port = 7200 + 10 * index;
        endpoints.peer = format!("lz4+tcp://127.0.0.1:{port}");
        endpoints.data_peer = format!("lz4+tcp://127.0.0.1:{}", port + 1);
        endpoints.reader_pub = format!("lz4+tcp://127.0.0.1:{}", port + 2);
        endpoints.broker_peer = Some(format!("lz4+tcp://127.0.0.1:{}", port + 3));
        endpoints.follower_pub = Some(format!("lz4+tcp://127.0.0.1:{}", port + 4));
        endpoints.kafka = Some(format!("tcp://127.0.0.1:{}", port + 5));
    }
    config.validate().unwrap();
}
