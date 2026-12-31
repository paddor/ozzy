use super::*;
use uuid::Uuid;

const THREE: &str = r#"
[cluster]
mode = "three"

[brokers.a.endpoints]
peer = "tcp://10.0.0.1:7100"
data_peer = "tcp://10.0.0.1:7101"
reader_pub = "tcp://10.0.0.1:7102"
broker_peer = "tcp://10.0.0.1:7103"
follower_pub = "tcp://10.0.0.1:7104"
kafka = "tcp://0.0.0.0:9092"
kafka_advertised = "tcp://a.example:9092"

[brokers.a.endpoints.local]
peer = "ipc:///run/ozzy/peer"
data_peer = "ipc:///run/ozzy/data"
reader_pub = "ipc:///run/ozzy/readers"

[brokers.a.devices.ssd]
root = "/var/lib/ozzy"
controller = "a"

[brokers.b.endpoints]
peer = "tcp://10.0.0.2:7100"
data_peer = "tcp://10.0.0.2:7101"
reader_pub = "tcp://10.0.0.2:7102"
broker_peer = "tcp://10.0.0.2:7103"
follower_pub = "tcp://10.0.0.2:7104"
kafka = "tcp://10.0.0.2:9092"

[brokers.b.devices.ssd]
root = "/var/lib/ozzy"
controller = "b"

[brokers.c.endpoints]
peer = "tcp://10.0.0.3:7100"
data_peer = "tcp://10.0.0.3:7101"
reader_pub = "tcp://10.0.0.3:7102"
broker_peer = "tcp://10.0.0.3:7103"
follower_pub = "tcp://10.0.0.3:7104"
kafka = "tcp://10.0.0.3:9092"

[brokers.c.devices.ssd]
root = "/var/lib/ozzy"
controller = "c"

[topics.orders]
"#;

fn deployment(config: &str) -> Deployment {
    let mut next = 0_u128;
    let ids = || {
        next += 1;
        Uuid::from_u128(next)
    };
    let validated = ozzy_config::Deployment::parse(config)
        .unwrap()
        .validate()
        .unwrap();
    let identity = validated.initialize(ids).unwrap().encode().unwrap();
    Deployment::parse(config, &identity).unwrap()
}

#[test]
fn a_gateway_listens_where_its_broker_says_and_reaches_it_locally() {
    let deployment = deployment(THREE);
    let settings = Settings::new(&deployment, "a", None).unwrap();
    assert_eq!(settings.node, deployment.node("a").unwrap());
    assert_eq!(settings.listen, "0.0.0.0:9092");
    let gateways: Vec<_> = (settings.gateways.iter())
        .map(|(_, address)| address.as_str())
        .collect();
    assert_eq!(
        gateways,
        ["a.example:9092", "10.0.0.2:9092", "10.0.0.3:9092"]
    );
    let endpoints: Vec<_> = (settings.target.brokers.iter())
        .map(|broker| broker.endpoint.to_string())
        .collect();
    assert_eq!(
        endpoints,
        [
            "ipc:///run/ozzy/peer",
            "tcp://10.0.0.2:7100",
            "tcp://10.0.0.3:7100"
        ]
    );
    assert!(settings.target.brokers[0].reader_endpoint.is_some());

    // The gateway beside `b` reaches every broker over TCP.
    let settings = Settings::new(&deployment, "b", None).unwrap();
    assert_eq!(settings.listen, "10.0.0.2:9092");
    assert_eq!(
        settings.target.brokers[0].endpoint.to_string(),
        "tcp://10.0.0.1:7100"
    );
}

#[test]
fn a_deployment_without_kafka_endpoints_has_no_gateway() {
    let plain: String = (THREE.lines())
        .filter(|line| !line.starts_with("kafka"))
        .flat_map(|line| [line, "\n"])
        .collect();
    let deployment = deployment(&plain);
    let error = Settings::new(&deployment, "a", None).unwrap_err();
    assert!(matches!(&error, SettingsError::NoListener(broker) if broker == "a"));
    assert!(matches!(
        Settings::new(&deployment, "nobody", None),
        Err(SettingsError::Deployment(DeploymentError::UnknownBroker(_)))
    ));
}
