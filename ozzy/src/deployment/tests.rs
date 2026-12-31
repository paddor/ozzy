use super::*;
use uuid::Uuid;

/// Three brokers on one host; `a` also has local endpoints and every
/// broker a Kafka listener.
const THREE: &str = r#"
[cluster]
mode = "three"

[brokers.a.endpoints]
peer = "tcp://127.0.0.1:7100"
data_peer = "tcp://127.0.0.1:7101"
reader_pub = "tcp://127.0.0.1:7102"
broker_peer = "tcp://127.0.0.1:7103"
follower_pub = "tcp://127.0.0.1:7104"
kafka = "tcp://0.0.0.0:9092"
kafka_advertised = "tcp://a.example:9092"

[brokers.a.endpoints.local]
peer = "ipc:///run/ozzy/a-peer"
data_peer = "ipc:///run/ozzy/a-data"
reader_pub = "ipc:///run/ozzy/a-readers"

[brokers.a.devices.ssd]
root = "/var/lib/ozzy/a"
controller = "a"

[brokers.b.endpoints]
peer = "tcp://127.0.0.1:7200"
data_peer = "tcp://127.0.0.1:7201"
reader_pub = "tcp://127.0.0.1:7202"
broker_peer = "tcp://127.0.0.1:7203"
follower_pub = "tcp://127.0.0.1:7204"
kafka = "tcp://127.0.0.1:9093"

[brokers.b.devices.ssd]
root = "/var/lib/ozzy/b"
controller = "b"

[brokers.c.endpoints]
peer = "tcp://127.0.0.1:7300"
data_peer = "tcp://127.0.0.1:7301"
reader_pub = "tcp://127.0.0.1:7302"
broker_peer = "tcp://127.0.0.1:7303"
follower_pub = "tcp://127.0.0.1:7304"
kafka = "tcp://127.0.0.1:9094"

[brokers.c.devices.ssd]
root = "/var/lib/ozzy/c"
controller = "c"

[topics.orders]
"#;

fn identity(config: &str) -> String {
    let mut next = 0_u128;
    let ids = || {
        next += 1;
        Uuid::from_u128(next)
    };
    let config = ozzy_config::Deployment::parse(config).unwrap();
    let validated = config.validate().unwrap();
    validated.initialize(ids).unwrap().encode().unwrap()
}

fn endpoints(address: &BrokerAddress) -> [String; 2] {
    [
        address.endpoint.to_string(),
        address.data_endpoint.to_string(),
    ]
}

#[test]
fn every_broker_is_reached_over_its_main_endpoints() {
    let deployment = Deployment::parse(THREE, &identity(THREE)).unwrap();
    let brokers = deployment.brokers(None).unwrap();
    assert_eq!(brokers.len(), 3);
    let nodes = ["a", "b", "c"].map(|name| deployment.node(name).unwrap());
    assert_eq!(brokers.iter().map(|b| b.node).collect::<Vec<_>>(), nodes);
    assert_eq!(
        endpoints(&brokers[0]),
        ["tcp://127.0.0.1:7100", "tcp://127.0.0.1:7101"]
    );
    assert!(
        brokers
            .iter()
            .all(|broker| broker.reader_endpoint.is_none())
    );
}

#[test]
fn a_client_beside_a_broker_takes_its_local_endpoints() {
    let deployment = Deployment::parse(THREE, &identity(THREE)).unwrap();
    let brokers = deployment.brokers(Some("a")).unwrap();
    assert_eq!(
        endpoints(&brokers[0]),
        ["ipc:///run/ozzy/a-peer", "ipc:///run/ozzy/a-data"]
    );
    let reader = brokers[0].reader_endpoint.as_ref().map(ToString::to_string);
    assert_eq!(reader.as_deref(), Some("ipc:///run/ozzy/a-readers"));
    // The other brokers are on other hosts.
    assert_eq!(
        endpoints(&brokers[1]),
        ["tcp://127.0.0.1:7200", "tcp://127.0.0.1:7201"]
    );
    assert!(brokers[1].reader_endpoint.is_none() && brokers[2].reader_endpoint.is_none());

    // A broker without local endpoints is reached over its main ones.
    let brokers = deployment.brokers(Some("b")).unwrap();
    assert!(
        brokers
            .iter()
            .all(|broker| broker.reader_endpoint.is_none())
    );
    assert!(matches!(
        deployment.brokers(Some("nobody")),
        Err(DeploymentError::UnknownBroker(name)) if name == "nobody"
    ));
}

#[test]
fn kafka_clients_get_the_advertised_address_of_every_gateway() {
    let deployment = Deployment::parse(THREE, &identity(THREE)).unwrap();
    let nodes = ["a", "b", "c"].map(|name| deployment.node(name).unwrap());
    assert_eq!(
        deployment.kafka(),
        [
            (nodes[0], "tcp://a.example:9092"),
            (nodes[1], "tcp://127.0.0.1:9093"),
            (nodes[2], "tcp://127.0.0.1:9094"),
        ]
    );
}

#[test]
fn an_identity_of_another_deployment_is_refused() {
    let single = THREE
        .split("[brokers.b.endpoints]")
        .next()
        .unwrap()
        .replace("mode = \"three\"", "mode = \"single\"")
        + "[topics.orders]\n";
    let other = identity(&single);
    assert!(matches!(
        Deployment::parse(THREE, &other),
        Err(DeploymentError::Config(_))
    ));
    assert!(Deployment::parse(&single, &other).is_ok());
}

#[test]
fn a_missing_file_names_its_path() {
    let missing = std::path::Path::new("/nonexistent/ozzy/deployment.toml");
    let error = Deployment::load(missing, missing).unwrap_err();
    assert!(matches!(&error, DeploymentError::Io { path, .. } if path == missing));
    assert!(
        error
            .to_string()
            .starts_with("/nonexistent/ozzy/deployment.toml: ")
    );
}

#[test]
fn a_client_has_a_key_exactly_when_the_brokers_have_one() {
    let public = |byte| crate::admin::PublicKey::from_bytes([byte; 32]).unwrap();
    let mut keyed = THREE.to_owned();
    for (name, byte) in [("a", 1), ("b", 2), ("c", 3)] {
        let table = format!("[brokers.{name}.endpoints]");
        let key = format!(
            "[brokers.{name}]\npublic_key = \"{}\"\n{table}",
            public(byte)
        );
        keyed = keyed.replace(&table, &key);
    }
    let key = SecretKey::generate();
    for (toml, needed) in [(THREE, false), (keyed.as_str(), true)] {
        let deployment = Deployment::parse(toml, &identity(toml)).unwrap();
        let own = needed.then(|| key.clone());
        let wrong = (!needed).then(|| key.clone());
        let target = deployment.target(None, own.clone()).unwrap();
        assert_eq!(target.key.is_some(), needed);
        let keys = target.brokers.iter().map(|broker| broker.public_key);
        let expected = [1, 2, 3].map(|byte| needed.then(|| public(byte)));
        assert_eq!(keys.collect::<Vec<_>>(), expected);
        let refused = deployment.target(None, wrong.clone()).unwrap_err();
        assert!(matches!(refused, DeploymentError::Key { needed: said } if said == needed));

        let mut config = deployment.config().clone();
        config.brokers.get_mut("b").unwrap().endpoints.admin = Some("ipc://@b".into());
        let address = admin_address(&config, "b", own.as_ref()).unwrap().unwrap();
        assert_eq!(address.endpoint, "ipc://@b");
        assert_eq!(
            address.keys.map(|(_, broker)| broker),
            needed.then(|| public(2))
        );
        assert!(admin_address(&config, "a", own.as_ref()).unwrap().is_none());
        assert!(admin_address(&config, "b", wrong.as_ref()).is_err());
        assert!(admin_address(&config, "nobody", own.as_ref()).is_err());
    }
}
