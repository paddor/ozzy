//! `AlterConfigs` and `IncrementalAlterConfigs` through the listener, in
//! front of brokers with an admin endpoint.

use super::topics::administered;
use super::*;

/// Kafka's operations of `IncrementalAlterConfigs`.
const SET: i8 = 0;
const DELETE: i8 = 1;
const APPEND: i8 = 2;

/// A resource and its changes: config, operation, value.
type Asked<'a> = (i8, &'a str, &'a [(&'a str, i8, Option<&'a str>)]);

impl Client {
    /// Change configs with `api`; the code of each resource.
    async fn alter(
        &mut self,
        (api, version): (Api, i16),
        asked: &[Asked<'_>],
        validate_only: bool,
    ) -> Vec<i16> {
        let flexible = api.flexible(version);
        let request = request_of(api, version, 77, |writer| {
            writer.count(Some(asked.len()), flexible);
            for (kind, name, changes) in asked {
                writer.i8(*kind);
                writer.string(name, flexible);
                writer.count(Some(changes.len()), flexible);
                for (config, operation, value) in *changes {
                    writer.string(config, flexible);
                    if api == Api::IncrementalAlterConfigs {
                        writer.i8(*operation);
                    }
                    writer.nullable_string(*value, flexible);
                    writer.tags(flexible);
                }
                writer.tags(flexible);
            }
            writer.bool(validate_only);
            writer.tags(flexible);
        });
        self.send(&request).await;
        let (echoed, bytes) = self.answer().await;
        assert_eq!(echoed, 77);
        let mut reader = Reader::new(&bytes);
        reader.tags(flexible).unwrap();
        assert_eq!(reader.i32().unwrap(), 0);
        let count = reader.count(flexible, 1).unwrap().unwrap();
        assert_eq!(count, asked.len());
        let codes = asked.iter().map(|(kind, name, _)| {
            let code = reader.i16().unwrap();
            let message = reader.nullable_string(flexible).unwrap();
            assert_eq!(
                message.is_some(),
                code != error::NONE,
                "{name}: {message:?}"
            );
            assert_eq!(reader.i8().unwrap(), *kind);
            assert_eq!(reader.string(flexible).unwrap(), *name);
            reader.tags(flexible).unwrap();
            code
        });
        let codes = codes.collect();
        reader.tags(flexible).unwrap();
        assert_eq!(reader.remaining(), 0);
        codes
    }
}

/// What the gateway tells of the retention of topic `name`: age and bytes,
/// and whether clients can change each.
async fn retention(fixture: &Fixture, name: &str) -> [(String, bool); 2] {
    let asked = [configs::Resource {
        kind: configs::TOPIC,
        name,
        names: None,
    }];
    let described = fixture.cluster.configs(&asked, &Rights::Trusted).await;
    ["retention.ms", "retention.bytes"].map(|config| {
        let mut entries = described[0].entries.iter();
        let entry = entries.find(|entry| entry.name == config).unwrap();
        (entry.value.clone(), !entry.read_only)
    })
}

async fn altering(mode: DeploymentMode) {
    let brokers = administered(mode, None).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let age = [("retention.ms", "60000")];
        let replicas = sentinel::NO_REPLICATION;
        client
            .create(7, &[("events", 1, replicas, &age)], false)
            .await;
        let kept = |age: &str, bytes: &str| [(age.to_owned(), true), (bytes.to_owned(), true)];
        assert_eq!(retention(fixture, "events").await, kept("60000", "-1"));

        // The incremental request leaves alone what it does not name.
        let some = (Api::IncrementalAlterConfigs, 1);
        let bytes = [("retention.bytes", SET, Some("8388608"))];
        let events = [(configs::TOPIC, "events", &bytes[..])];
        assert_eq!(client.alter(some, &events, true).await, [error::NONE]);
        assert_eq!(retention(fixture, "events").await, kept("60000", "-1"));
        assert_eq!(client.alter(some, &events, false).await, [error::NONE]);
        assert_eq!(retention(fixture, "events").await, kept("60000", "8388608"));
        let unbound = [("retention.ms", DELETE, None)];
        let some = (Api::IncrementalAlterConfigs, 0);
        let events = [(configs::TOPIC, "events", &unbound[..])];
        assert_eq!(client.alter(some, &events, false).await, [error::NONE]);
        assert_eq!(retention(fixture, "events").await, kept("-1", "8388608"));

        // The other one sets every config anew.
        for (version, age) in [(0, "7000"), (1, "8000"), (2, "9000")] {
            let whole = [
                ("retention.ms", SET, Some(age)),
                ("cleanup.policy", SET, Some("delete")),
            ];
            let asked = [(configs::TOPIC, "events", &whole[..])];
            let codes = client.alter((Api::AlterConfigs, version), &asked, false);
            assert_eq!(codes.await, [error::NONE], "version {version}");
            assert_eq!(retention(fixture, "events").await, kept(age, "-1"));
        }

        // What is refused changes nothing, whatever else is asked for.
        let refused = [
            (configs::TOPIC, TOPIC, &bytes[..]),
            (configs::TOPIC, "nothing", &bytes),
            (configs::BROKER, "0", &bytes),
            (
                configs::TOPIC,
                "events",
                &[("cleanup.policy", APPEND, Some("compact"))],
            ),
        ];
        let expected = [
            error::POLICY_VIOLATION,
            error::UNKNOWN_TOPIC_OR_PARTITION,
            error::POLICY_VIOLATION,
            error::INVALID_CONFIG,
        ];
        assert_eq!(client.alter(some, &refused, false).await, expected);
        // Less than a segment is too little for the brokers.
        let little = [("retention.bytes", SET, Some("1"))];
        let events = [(configs::TOPIC, "events", &little[..])];
        for validate_only in [true, false] {
            let codes = client.alter(some, &events, validate_only).await;
            assert_eq!(codes, [error::INVALID_CONFIG], "{validate_only}");
        }
        assert_eq!(retention(fixture, "events").await, kept("9000", "-1"));
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_created_topics_retention_changes_on_a_single_broker() {
    altering(DeploymentMode::Single).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_created_topics_retention_changes_on_three_brokers() {
    altering(DeploymentMode::Three).await;
}
