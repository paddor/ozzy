//! Users that sign in over TLS: how they get in, what they may do, and when
//! their connections end.

use super::groups::{serve_grouped, with_groups_topic};
use super::produce::sample;
use super::topics::administered;
use super::*;
use crate::api::tests::{advertised_with_groups, with_sasl};
use crate::batch::tests::encode;
use crate::sasl::Mechanism;
use crate::scram::{Hash, tests::Client as ScramClient};
use crate::server::signin::SignIn;
use crate::users::{self, Publisher, Users, tests::user};
use ozzy::{SecretKey, admin::PrincipalRow};
use std::sync::Arc;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::ring::default_provider,
    pki_types::{PrivateKeyDer, ServerName},
};

/// The name in the gateway's certificate.
const HOST: &str = "gateway.test";

/// Both ends' TLS configs, for a certificate made up for this test.
fn tls() -> (Arc<ServerConfig>, TlsConnector) {
    let made = rcgen::generate_simple_self_signed([HOST.to_owned()]).unwrap();
    let key = PrivateKeyDer::try_from(made.signing_key.serialize_der()).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(made.cert.der().clone()).unwrap();
    let provider = Arc::new(default_provider());
    let server = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![made.cert.der().clone()], key)
        .unwrap();
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (Arc::new(server), TlsConnector::from(Arc::new(client)))
}

/// A gateway whose users sign in.
struct Guarded<'f> {
    fixture: &'f Fixture,
    connector: TlsConnector,
    publisher: Publisher,
}

/// Run `test` against a gateway with groups beside broker 0 of `brokers`,
/// which `rows` may use.
async fn guarded(
    brokers: ozzy_sim::broker::Cluster,
    rows: impl IntoIterator<Item = PrincipalRow>,
    limits: Limits,
    test: impl AsyncFnOnce(&Guarded<'_>),
) {
    let (fixture, listener) = fixture(brokers).await;
    let (server, connector) = tls();
    let (_config, current) = tokio::sync::watch::channel(server);
    let (publisher, directory) = users::directory();
    publisher.publish(Some(Users::new(rows)));
    let door = SignIn::new(current, directory.clone(), &SecretKey::generate());
    let door = Door::Users(Box::new(door));
    let groups = super::groups::fresh(&fixture);
    let transactions = super::transactions::new(&fixture);
    let guarded = Guarded {
        fixture: &fixture,
        connector,
        publisher,
    };
    let bounded = tokio::time::timeout(Duration::from_secs(60), test(&guarded));
    let workers = vec![(listener, &fixture.cluster)];
    tokio::select! {
        never = serve_grouped(&fixture, workers, (&groups, Some(&transactions)), (&door, Some(directory)), limits) => match never {},
        finished = bounded => finished.expect("the gateway made no bounded progress"),
    }
    fixture.shutdown().await;
}

impl Guarded<'_> {
    /// A connection that is encrypted and not signed in.
    async fn connect(&self) -> Client {
        let stream = TcpStream::connect(self.fixture.address).await.unwrap();
        let host = ServerName::try_from(HOST).unwrap();
        Client(Box::new(
            self.connector.connect(host, stream).await.unwrap(),
        ))
    }

    /// [`Self::connect`], or `None` if the gateway closes the connection.
    async fn try_connect(&self) -> Option<()> {
        let stream = TcpStream::connect(self.fixture.address).await.unwrap();
        let host = ServerName::try_from(HOST).unwrap();
        self.connector.connect(host, stream).await.ok().map(drop)
    }

    /// A connection signed in as `user`.
    async fn signed_in(&self, user: &str, password: &str) -> Client {
        let mut client = self.connect().await;
        client
            .sign_in(Mechanism::Sha256, user, password)
            .await
            .unwrap();
        client
    }
}

impl Client {
    /// The code and mechanisms of a `SaslHandshake`.
    async fn handshake(&mut self, mechanism: &str) -> (i16, Vec<String>) {
        self.send(&request_of(Api::SaslHandshake, 1, 1, |writer| {
            writer.string(mechanism, false);
        }))
        .await;
        let (_, bytes) = self.answer().await;
        let mut reader = Reader::new(&bytes);
        let error = reader.i16().unwrap();
        let count = reader.count(false, 2).unwrap().unwrap();
        let names = (0..count).map(|_| reader.string(false).unwrap().to_owned());
        (error, names.collect())
    }

    /// The gateway's token in answer to `token`, or its code.
    async fn token(&mut self, version: i16, token: &[u8]) -> Result<Vec<u8>, i16> {
        let flexible = version >= 2;
        self.send(&request_of(Api::SaslAuthenticate, version, 2, |writer| {
            writer.nullable_bytes(Some(token), flexible);
            writer.tags(flexible);
        }))
        .await;
        let (_, bytes) = self.answer().await;
        let mut reader = Reader::new(&bytes);
        reader.tags(flexible).unwrap();
        let error = reader.i16().unwrap();
        let message = reader.nullable_string(flexible).unwrap();
        assert_eq!(message.is_some(), error != error::NONE);
        let token = reader.nullable_bytes(flexible).unwrap().unwrap().to_vec();
        if version >= 1 {
            assert_eq!(reader.i64(), Ok(0), "a sign-in lasts");
        }
        reader.tags(flexible).unwrap();
        assert_eq!(reader.remaining(), 0);
        if error == error::NONE {
            Ok(token)
        } else {
            Err(error)
        }
    }

    async fn sign_in(
        &mut self,
        mechanism: Mechanism,
        user: &str,
        password: &str,
    ) -> Result<(), i16> {
        assert_eq!(self.handshake(mechanism.name()).await.0, error::NONE);
        let hash = match mechanism {
            Mechanism::Plain => {
                let token = format!("\0{user}\0{password}");
                assert_eq!(self.token(0, token.as_bytes()).await?, b"");
                return Ok(());
            }
            Mechanism::Sha256 => Hash::Sha256,
            Mechanism::Sha512 => Hash::Sha512,
        };
        let scram = ScramClient::new(hash, user, "client-nonce");
        let challenge = self.token(1, scram.first().as_bytes()).await?;
        let challenge = String::from_utf8(challenge).unwrap();
        let (last, server) = scram.last(&challenge, password);
        assert_eq!(self.token(2, last.as_bytes()).await?, server.as_bytes());
        Ok(())
    }
}

const MECHANISMS: [Mechanism; 3] = Mechanism::ALL;

#[tokio::test(flavor = "current_thread")]
async fn a_user_signs_in_with_each_mechanism_and_nobody_else_does() {
    let brokers = ozzy_sim::broker::Cluster::new(DeploymentMode::Single).await;
    let rows = [user("alice", "secret", TOPIC)];
    guarded(brokers, rows, Limits::default(), async |gateway| {
        for mechanism in MECHANISMS {
            let mut client = gateway.connect().await;
            // The versions are told first, and once signed in again.
            for signed_in in [false, true] {
                client.send(&versions_request(3, 1)).await;
                let (_, bytes) = client.answer().await;
                let listed = versions_answer(&mut Reader::new(&bytes), 3);
                assert_eq!(listed.1, with_sasl(advertised_with_groups()));
                if !signed_in {
                    client.sign_in(mechanism, "alice", "secret").await.unwrap();
                }
            }
            let read = client.metadata(9, Some(&[TOPIC])).await;
            assert_eq!(read.topics[0].error, error::NONE);

            for (name, password) in [("alice", "Secret"), ("bob", "secret"), ("", "")] {
                let mut client = gateway.connect().await;
                let refused = client.sign_in(mechanism, name, password).await;
                assert_eq!(refused, Err(error::SASL_AUTHENTICATION_FAILED));
                client.closed().await;
            }
        }
        // Another mechanism is refused with those there are.
        let mut client = gateway.connect().await;
        let (code, names) = client.handshake("GSSAPI").await;
        assert_eq!(code, error::UNSUPPORTED_SASL_MECHANISM);
        assert_eq!(names, ["SCRAM-SHA-256", "SCRAM-SHA-512", "PLAIN"]);
        client
            .sign_in(Mechanism::Plain, "alice", "secret")
            .await
            .unwrap();
        // Signing in again is no request of a client that is in.
        client
            .send(&request_of(Api::SaslHandshake, 1, 1, |writer| {
                writer.string("PLAIN", false);
            }))
            .await;
        client.closed().await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_client_that_is_not_signed_in_gets_nothing() {
    let brokers = ozzy_sim::broker::Cluster::new(DeploymentMode::Single).await;
    let limits = Limits {
        sign_in: Duration::from_secs(2),
        ..Limits::default()
    };
    let rows = [user("alice", "secret", TOPIC)];
    guarded(brokers, rows, limits, async |gateway| {
        // One that does not even speak, and one that stops after TLS, are
        // closed in time.
        let silent = Client::connect(gateway.fixture.address).await;
        silent.closed().await;
        gateway.connect().await.closed().await;
        let mut early = gateway.connect().await;
        early
            .send(&request_of(Api::Metadata, 9, 1, |writer| {
                body(writer, 9, None);
            }))
            .await;
        early.closed().await;
        // A token before its mechanism.
        let mut early = gateway.connect().await;
        early
            .send(&request_of(Api::SaslAuthenticate, 2, 1, |writer| {
                writer.nullable_bytes(Some(b"\0alice\0secret"), true);
                writer.tags(true);
            }))
            .await;
        early.closed().await;
        // A size no sign-in has.
        let mut large = gateway.connect().await;
        large.send(&(1024 * 1024_i32).to_be_bytes()).await;
        large.closed().await;
        // While the users are not known, nobody learns that they failed.
        gateway.publisher.publish(None);
        let mut client = gateway.connect().await;
        assert_eq!(client.handshake("PLAIN").await.0, error::NONE);
        client
            .send(&request_of(Api::SaslAuthenticate, 2, 1, |writer| {
                writer.nullable_bytes(Some(b"\0alice\0secret"), true);
                writer.tags(true);
            }))
            .await;
        client.closed().await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_connection_ends_when_its_user_changes() {
    let brokers = ozzy_sim::broker::Cluster::new(DeploymentMode::Single).await;
    let (alice, bob) = (user("alice", "a", TOPIC), user("bob", "b", TOPIC));
    let rows = [alice.clone(), bob.clone()];
    guarded(brokers, rows, Limits::default(), async |gateway| {
        let changed = gateway.signed_in("alice", "a").await;
        let mut kept = gateway.signed_in("bob", "b").await;
        let mut fewer = alice.clone();
        fewer.principal.read.clear();
        gateway
            .publisher
            .publish(Some(Users::new([fewer, bob.clone()])));
        changed.closed().await;
        let read = kept.metadata(9, Some(&[TOPIC])).await;
        assert_eq!(read.topics[0].error, error::NONE);
        // The user signs in again, with the rights it has now.
        let mut again = gateway.signed_in("alice", "a").await;
        let read = again.metadata(9, Some(&[TOPIC])).await;
        assert_eq!(read.topics[0].error, error::TOPIC_AUTHORIZATION_FAILED);
        gateway.publisher.publish(Some(Users::new([alice.clone()])));
        kept.closed().await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_user_does_with_topics_what_its_rights_allow() {
    let brokers = administered(DeploymentMode::Single, None).await;
    let mut maker = user("maker", "m", "made-*");
    maker.principal.read.clear();
    maker.principal.manage = vec!["made-*".parse().unwrap()];
    maker.principal.write = vec![TOPIC.parse().unwrap()];
    let rows = [user("reader", "r", TOPIC), maker];
    guarded(brokers, rows, Limits::default(), async |gateway| {
        let mut reader = gateway.signed_in("reader", "r").await;
        let mut maker = gateway.signed_in("maker", "m").await;
        let batch = encode(None, 0, 1_700_000_000_000, &sample("a"));
        let refused = (error::TOPIC_AUTHORIZATION_FAILED, sentinel::NO_OFFSET);
        assert_eq!(reader.append(9, 0, &batch).await, refused);
        assert_eq!(maker.append(9, 0, &batch).await, (error::NONE, 0));

        assert_eq!(
            reader.fetch_one(0, 0, (500, 1 << 20)).await.error,
            error::NONE
        );
        let fetched = maker.fetch_one(0, 0, (30_000, 1 << 20)).await;
        assert_eq!(fetched.error, error::TOPIC_AUTHORIZATION_FAILED);
        assert_eq!(fetched.records, b"");
        let latest = [(TOPIC, vec![(0, sentinel::LATEST_TIMESTAMP)])];
        let listed = reader.list(6, &latest).await[0];
        assert_eq!((listed.error, listed.offset), (error::NONE, 3));
        let listed = maker.list(6, &latest).await[0];
        assert_eq!((listed.error, listed.offset), refused);

        // Topics are created and deleted by who manages them, and listed to
        // who has any right on them.
        let asked = [("made-one", 1, 1, &[][..]), ("other", 1, 1, &[][..])];
        let made = maker.create(7, &asked, false).await;
        let codes = |made: &[super::topics::Made]| made.iter().map(|m| m.error).collect::<Vec<_>>();
        assert_eq!(
            codes(&made),
            [error::NONE, error::TOPIC_AUTHORIZATION_FAILED]
        );
        let denied = reader.create(7, &asked[..1], false).await;
        assert_eq!(codes(&denied), [error::TOPIC_AUTHORIZATION_FAILED]);
        assert_eq!(reader.listed().await, [TOPIC]);
        assert_eq!(maker.listed().await, [TOPIC, "made-one"]);
        // Nobody learns whether a topic exists that is not theirs.
        let named = reader.metadata(9, Some(&["made-one", "missing"])).await;
        let named: Vec<_> = named.topics.iter().map(|topic| topic.error).collect();
        assert_eq!(named, [error::TOPIC_AUTHORIZATION_FAILED; 2]);
        let more = [("made-one", 2), ("other", 2)];
        let denied = [error::TOPIC_AUTHORIZATION_FAILED; 2];
        assert_eq!(reader.grow(3, &more, false).await, denied);
        let grown = maker.grow(3, &more, false).await;
        assert_eq!(grown, [error::NONE, error::TOPIC_AUTHORIZATION_FAILED]);
        let id = made[0].id;
        let gone = reader
            .delete(6, &[(None, id), (Some("made-one"), [0; 16])])
            .await;
        let gone: Vec<_> = gone
            .into_iter()
            .map(|(name, _, code)| (name, code))
            .collect();
        let expected = [
            (None, error::UNKNOWN_TOPIC_ID),
            (
                Some("made-one".to_owned()),
                error::TOPIC_AUTHORIZATION_FAILED,
            ),
        ];
        assert_eq!(gone, expected);
        let gone = maker.delete(6, &[(None, id)]).await;
        assert_eq!(gone[0].2, error::NONE);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_user_uses_the_groups_its_rights_name() {
    use super::groups::{join_of, offsets::commit_of};
    let brokers = with_groups_topic(DeploymentMode::Single).await;
    let mut billing = user("billing", "b", TOPIC);
    billing.principal.groups = vec!["billing-*".parse().unwrap()];
    // May use the same groups, and read none of their topics.
    let mut other = user("other", "o", "other");
    other.principal.groups = vec!["billing-*".parse().unwrap(), "other".parse().unwrap()];
    guarded(
        brokers,
        [billing, other],
        Limits::default(),
        async |gateway| {
            let mut client = gateway.signed_in("billing", "b").await;
            let mut stranger = gateway.signed_in("other", "o").await;
            assert_eq!(client.find("billing-1").await.0, error::NONE);
            let denied = error::GROUP_AUTHORIZATION_FAILED;
            assert_eq!(client.find("other").await.0, denied);
            assert_eq!(client.join(5, &join_of("other", "")).await.error, denied);
            assert_eq!(client.heartbeat("other", 1, "m").await, denied);
            assert_eq!(
                client.commit(&commit_of("other", -1, "", 5)).await,
                [denied; 2]
            );
            assert_eq!(client.offsets("other").await.0, denied);

            assert_eq!(
                client.commit(&commit_of("billing-1", -1, "", 5)).await,
                [error::NONE; 2]
            );
            let unread = error::TOPIC_AUTHORIZATION_FAILED;
            let commit = commit_of("billing-1", -1, "", 9);
            assert_eq!(stranger.commit(&commit).await, [unread; 2]);
            let kept = |offset| {
                vec![
                    (0, offset, "note".to_owned()),
                    (1, offset, "note".to_owned()),
                ]
            };
            assert_eq!(client.offsets("billing-1").await, (error::NONE, kept(5)));
            let hidden = vec![
                (0, sentinel::NO_OFFSET, String::new()),
                (1, sentinel::NO_OFFSET, String::new()),
            ];
            assert_eq!(stranger.offsets("billing-1").await, (error::NONE, hidden));

            assert_eq!(client.join_new("billing-1").await.error, error::NONE);
            assert_eq!(client.list_groups().await.1.len(), 1);
            // Groups that no longer exist to someone without a right on them.
            let mut nobody = gateway.signed_in("other", "o").await;
            assert_eq!(nobody.list_groups().await.1.len(), 1);
            let mut fewer = user("other", "o", TOPIC);
            fewer.principal.groups = vec!["other".parse().unwrap()];
            let mut billing = user("billing", "b", TOPIC);
            billing.principal.groups = vec!["billing-*".parse().unwrap()];
            gateway
                .publisher
                .publish(Some(Users::new([billing, fewer])));
            nobody.closed().await;
            let mut nobody = gateway.signed_in("other", "o").await;
            assert_eq!(nobody.list_groups().await, (error::NONE, vec![]));
        },
    )
    .await;
}

/// A transactional ID needs the right of a group with its name. What is written
/// and committed under it needs the same rights as without a transaction.
#[tokio::test(flavor = "current_thread")]
async fn a_user_uses_the_transactional_ids_its_rights_name() {
    use super::groups::offsets::commit_of;
    let brokers = super::transactions::brokers(DeploymentMode::Single).await;
    let mut billing = user("billing", "b", TOPIC);
    billing.principal.write = vec![TOPIC.parse().unwrap()];
    billing.principal.groups = vec!["billing-*".parse().unwrap()];
    guarded(brokers, [billing], Limits::default(), async |gateway| {
        let mut client = gateway.signed_in("billing", "b").await;
        let denied = error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED;
        assert_eq!(client.start("other", None).await, Err(denied));
        let by = client.start("billing-1", None).await.unwrap();
        let (own, other) = (("billing-1", by), ("other", by));
        let topic = [(TOPIC, vec![0])];
        assert_eq!(client.add_partitions(other, &topic).await, [denied]);
        assert_eq!(client.add_offsets(other, "billing-1").await, denied);
        assert_eq!(client.end("other", by, true).await, denied);
        let mut commit = commit_of("billing-1", sentinel::NO_GENERATION, "", 5);
        commit.transaction = Some((by.producer, by.epoch));
        assert_eq!(client.commit_with("other", &commit).await, [denied; 2]);
        let good = encode(None, 0, 1, &sample("one"));
        let records = [(TOPIC, vec![(0, Some(&good[..]))])];
        let settings = (Some("other"), sentinel::ACKS_ALL, 1000);
        let answer = client.produce_with(9, settings, &records).await;
        assert_eq!(answer[0].1[0].error, denied);

        let hidden = [(TOPIC, vec![0]), ("audit", vec![0]), (GROUPS, vec![0])];
        let expected = [
            error::OPERATION_NOT_ATTEMPTED,
            error::TOPIC_AUTHORIZATION_FAILED,
            error::UNKNOWN_TOPIC_OR_PARTITION,
        ];
        assert_eq!(client.add_partitions(own, &hidden).await, expected);
        let group = client.add_offsets(own, "other").await;
        assert_eq!(group, error::GROUP_AUTHORIZATION_FAILED);
        assert_eq!(client.add_partitions(own, &topic).await, [error::NONE]);
        assert_eq!(client.add_offsets(own, "billing-1").await, error::NONE);
        let codes = client.commit_with("billing-1", &commit).await;
        assert_eq!(codes, [error::NONE; 2]);
        assert_eq!(client.end("billing-1", by, true).await, error::NONE);
    })
    .await;
}

/// Clients that do not sign in leave room for others, and give theirs back.
#[tokio::test(flavor = "current_thread")]
async fn an_address_has_few_clients_that_are_not_signed_in() {
    let limits = Limits {
        signing: crate::server::signin::Signing {
            clients: 4,
            per_address: 2,
        },
        ..Limits::default()
    };
    let brokers = with_groups_topic(DeploymentMode::Single).await;
    guarded(
        brokers,
        [user("alice", "secret", "orders")],
        limits,
        async |gateway| {
            // Whoever is signed in takes no such place.
            let _one = gateway.signed_in("alice", "secret").await;
            let _two = gateway.signed_in("alice", "secret").await;
            let _three = gateway.signed_in("alice", "secret").await;
            let idle = [gateway.connect().await, gateway.connect().await];
            let mut refused = TcpStream::connect(gateway.fixture.address).await.unwrap();
            let mut byte = [0; 1];
            let read = tokio::io::AsyncReadExt::read(&mut refused, &mut byte).await;
            assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
            drop(idle);
            while gateway.try_connect().await.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await;
}
