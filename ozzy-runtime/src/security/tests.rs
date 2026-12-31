use super::*;
use crate::transport::{peer_identity, socket_options};
use bytes::Bytes;
use omq_tokio::{Context, IdentitySocket, Message, SocketType};
use ozzy_proto::access::{Policy, Principal};
use std::time::Duration;

/// A policy that knows the clients with these keys.
fn policy(keys: &[PublicKey]) -> Policy {
    Policy::default().with_principals([&Principal {
        name: "billing".into(),
        keys: keys.to_vec(),
        ..Principal::default()
    }])
}

#[test]
fn an_identity_needs_the_key_it_belongs_to() {
    let [broker, client, stranger] = [1, 2, 3].map(|n| PublicKey::from_bytes([n; 32]).unwrap());
    let (node, label) = (NodeId::from_bytes([9; 16]), NodeId::from_bytes([0; 16]));
    let policy = SharedPolicy::new(policy(&[client]));
    let admission = Admission {
        brokers: Arc::new([(node, broker), (label, broker)].into()),
        policy: Some(policy.clone()),
        refusals: Arc::default(),
    };
    let own = |key: PublicKey| key.node_id([7; 8]);
    for (identity, admitted) in [
        (node, [true, false, false]),
        (label, [true, false, false]),
        // The policy knows brokers' keys for their SDK clients, not this one.
        (own(broker), [false; 3]),
        (own(client), [false, true, false]),
        (own(stranger), [false; 3]),
    ] {
        let found = [broker, client, stranger]
            .map(|key| admission.admits_identity(&key, Some(&peer_identity(identity))));
        assert_eq!(found, admitted, "{identity:?}");
    }
    let malformed = [None, Some(&[][..]), Some(&[7; 15]), Some(&[0; 16])];
    for identity in malformed {
        assert!(!admission.admits_identity(&client, identity));
    }
    // Without a quorum no broker reads the catalog, so none may wait for it to
    // say that it refuses another one.
    let refusal = |key, node| admission.refusal(key, Some(&peer_identity(node)));
    let reason = refusal(&stranger, node).unwrap();
    assert!(reason.contains("another `public_key`"), "{reason}");
    assert!(refusal(&client, own(broker)).is_some());
    // A client's key opens no socket for brokers, whatever the policy says.
    let brokers = Admission {
        policy: None,
        ..admission.clone()
    };
    let admits = |key, node| brokers.admits_identity(key, Some(&peer_identity(node)));
    assert!(admits(&broker, node));
    assert!(!admits(&client, own(client)));
    let reason = brokers.refusal(&client, Some(&peer_identity(own(client))));
    assert!(reason.unwrap().contains("only brokers"), "{reason:?}");
    // The next connection meets the policy of that moment.
    policy.replace(Policy::default());
    assert_eq!(refusal(&stranger, own(stranger)), None);
    assert!(!admission.admits_identity(&client, Some(&peer_identity(own(client)))));
}

struct Server {
    socket: IdentitySocket,
    endpoint: Endpoint,
    key: PublicKey,
    policy: SharedPolicy,
}

/// A PEER of a broker with a new key, which knows `clients`.
async fn server(context: &Context, clients: &[PublicKey]) -> Server {
    let key = SecretKey::generate();
    let policy = SharedPolicy::new(policy(clients));
    let security = BrokerSecurity::new(key.clone(), BTreeMap::new(), policy.clone());
    let identity = peer_identity(NodeId::new());
    // Without `router_mandatory` a send to an absent peer succeeds.
    let options = socket_options().identity(identity).router_mandatory(true);
    let options = security.server(options);
    let socket = context.socket(SocketType::Peer, options);
    let name = format!("ipc://@ozzy-security-{}", ozzy_proto::RequestId::new());
    let endpoint: Endpoint = name.parse().unwrap();
    socket.bind(endpoint.clone()).await.unwrap();
    Server {
        socket: socket.identity_routing().unwrap(),
        endpoint,
        key: key.public(),
        policy,
    }
}

/// A PEER with `key`, under one of the key's node IDs.
fn client(context: &Context, key: &SecretKey, server: &PublicKey) -> (IdentitySocket, Bytes) {
    let identity = peer_identity(key.public().fresh_node_id());
    let options = key.client(socket_options().identity(identity.clone()), server);
    let socket = context.socket(SocketType::Peer, options);
    (socket.identity_routing().unwrap(), identity)
}

/// Send one message from `server` to `client` once they are connected.
async fn reaches(server: &Server, client: &IdentitySocket, identity: &Bytes) {
    let sent = async {
        while server
            .socket
            .try_send_to(identity, Message::single("hello"))
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        client.recv().await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(5), sent)
        .await
        .expect("the client is connected");
}

/// Whether `client` has a connection that finished its handshake.
async fn connected(client: &IdentitySocket) -> bool {
    let connections = client.connections().await.unwrap();
    connections.iter().any(|one| one.peer_info.is_some())
}

#[tokio::test]
async fn one_socket_reaches_brokers_with_different_keys() {
    let context = Context::new();
    let key = SecretKey::generate();
    let servers = [
        server(&context, &[key.public()]).await,
        server(&context, &[key.public()]).await,
    ];
    let (client, identity) = client(&context, &key, &servers[0].key);
    for server in &servers {
        connect(&client, server.endpoint.clone(), Some(&server.key))
            .await
            .unwrap();
    }
    for server in &servers {
        reaches(server, &client, &identity).await;
    }
}

#[tokio::test]
async fn a_client_that_came_too_early_connects_once_its_key_is_known() {
    let context = Context::new();
    let key = SecretKey::generate();
    let server = server(&context, &[]).await;
    let (client, identity) = client(&context, &key, &server.key);
    let mut events = client.monitor();
    connect(&client, server.endpoint.clone(), Some(&server.key))
        .await
        .unwrap();
    let refused = async {
        while !matches!(
            events.recv().await.unwrap(),
            omq_tokio::MonitorEvent::HandshakeFailed { .. }
        ) {}
    };
    tokio::time::timeout(Duration::from_secs(5), refused)
        .await
        .expect("the server refuses the key");
    server.policy.replace(policy(&[key.public()]));
    reaches(&server, &client, &identity).await;
}

#[tokio::test]
async fn a_peer_with_the_wrong_key_never_connects() {
    let context = Context::new();
    let [known, unknown] = [SecretKey::generate(), SecretKey::generate()];
    let server = server(&context, &[known.public()]).await;
    let (good, identity) = client(&context, &known, &server.key);
    let (stranger, _) = client(&context, &unknown, &server.key);
    let (misled, _) = client(&context, &known, &unknown.public());
    let endpoint = || server.endpoint.clone();
    connect(&stranger, endpoint(), Some(&server.key))
        .await
        .unwrap();
    connect(&misled, endpoint(), Some(&unknown.public()))
        .await
        .unwrap();
    let plain = context.socket(
        SocketType::Peer,
        socket_options().identity(identity.clone()),
    );
    connect(&plain, endpoint(), None).await.unwrap();
    // The others dialed first and had the time of a whole handshake.
    connect(&good, endpoint(), Some(&server.key)).await.unwrap();
    reaches(&server, &good, &identity).await;
    for refused in [&stranger, &misled, &plain.identity_routing().unwrap()] {
        assert!(!connected(refused).await);
    }
    assert!(connected(&good).await);
    let keyless = context.socket(SocketType::Peer, socket_options());
    let refused = connect(&keyless, endpoint(), Some(&server.key)).await;
    assert!(matches!(refused, Err(omq_tokio::Error::Config(_))));
}
