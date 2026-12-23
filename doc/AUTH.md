# Authentication and authorization

Status: proposal. Only phase 1, the preparation, is done. When a phase lands, its
contract moves to the page that owns it and the text here shrinks to match.

Today every endpoint is open: `--trusted-transport` states that the network is
trusted, and a node ID is a claim. This page proposes how clients, brokers, and
admins prove who they are, and what each may do.

## Goals

- Clients, brokers, and admins authenticate with keys. Traffic is encrypted.
- Each client gets rights per topic. A client without a right learns nothing,
  not even whether the topic exists.
- Fail closed. A deployment is either trusted or authenticated, never mixed.
- No new client commands, and no per-record cost beyond encryption. Only the
  admin endpoint gets new requests.

Not covered:

- Records at rest.
- A compromised broker. Brokers trust each other.
- Clients that write to the same topic. They can disturb each other, for
  example by taking over a producer ID they know.

## Transport: CURVE

OMQ's CURVE mechanism authenticates both ends by Curve25519 key and encrypts
every frame. Ozzy adds no cryptography of its own.

| Socket | Role | Connects to |
| --- | --- | --- |
| Broker control PEER | server for binds, client for broker dials | brokers with a higher node ID |
| Broker data PEER, reader PUB, follower PUB, admin PEER | server | - |
| Broker repair PEER, follower SUB | client | one broker each |
| SDK control PEER, data PEER | client | every broker |
| SDK reader SUB | client | one broker each |
| Admin client PEER | client | one broker |

- OMQ sets the mechanism per socket, and a CURVE client names one server key.
  Two rows need more: the broker control PEER binds and dials, and the SDK
  PEERs dial brokers with different keys.
- OMQ needs a small addition: `connect_with_mechanism(endpoint, mechanism)`,
  an endpoint override like `connect_with_compression_options`. Each endpoint
  already captures its own options, and the codec already reads the mechanism
  from that capture.
- `lz4+tcp://` and `zstd+tcp://` are refused with CURVE, as OMQ does:
  compressed sizes leak plaintext. APPEND compression stays on. It has the same
  leak in theory when one APPEND mixes a secret with input an attacker chose;
  such a producer selects `Compression::Raw`.
- `inproc://` carries no mechanism. An authenticated deployment refuses it
  outside tests.
- `ipc://` endpoints authenticate too, `local` ones included.

## Identity: node IDs bound to keys

A client uses one node ID on three sockets: control PEER, data PEER, and reader
SUB. OMQ stops another key from taking a routing identity that is in use on the
same socket. It cannot compare keys across sockets, so another client could
claim the node ID on the reader PUB and receive its records.

The node ID therefore proves its key:

    client node ID = BLAKE3(context || public key)[0..8] || 8 random bytes

One check runs in the CURVE authenticator of every broker socket, with the
verified key and the claimed identity:

| Claimed identity | Required key |
| --- | --- |
| A configured broker's node ID | That broker's |
| A repair label from a configured broker to this one | That broker's |
| Anything else | A known key whose tag is the first 8 bytes |

- The check reads only the policy snapshot. Sockets share no other state.
- After it, a node ID names a principal everywhere. `ReaderGrants`, the link
  sessions, and subscription revocation stay as they are.
- A process still draws a fresh node ID per SDK owner, so many processes can
  share one key.
- To pass as another client, an attacker needs an enrolled key with the same
  64-bit tag. Brokers refuse a principal whose key has the tag of another
  principal's key.
- A key in the TOML wins over the same key in the catalog. The TOML may differ
  between brokers during a rolling restart, so it does not decide whether an
  entry is accepted.
- The catalog owner is an SDK client inside the broker. It uses the broker's
  key, which may read and write topics whose name starts with `_`. No client
  key may.

`DeploymentIdentity::principals` is not the place for keys. The replica
configuration digest covers it, so a new key would no longer match the formatted
stores.

## Where keys and rights live

| Place | Holds | Changed by |
| --- | --- | --- |
| Deployment TOML | `public_key` in each `[brokers.NAME]`, and `[admins.NAME]` keys | editing it and restarting brokers one by one |
| Key file | One secret key | its owner |
| Catalog topic `__catalog` | Every other principal: keys and rights | an admin, while the brokers run |

Brokers need each other's keys before they can replicate anything, so those stay
in the TOML. Admins are there too: the first admin exists before the first
start, and an operator who locked everyone out can still add one.

Rights live in the catalog because three brokers must agree on them. With a file
per broker, one missed copy gives a client different rights on different
partitions, a failover changes what it may do, and a revoked key still works on
one broker. The catalog confirms each change by disk quorum, and every broker
applies the changes in one order.

- `ozzy keygen --out FILE` creates the key file with mode 0600, refuses to
  overwrite, and prints the public key in Z85.
- Loading a key file that others can read fails.
- The TOML decides which kind of deployment it is. Either every broker has a
  `public_key`, or none has. `serve` and `recover` take `--key` with keys and
  `--trusted-transport` without. Anything else fails, as does a key that does
  not match the broker's `public_key`.
- The TOML holds only public keys, so clients may read it.

A principal in the catalog, as an entry holds it:

```toml
[principal]
name = "billing"
keys = ["<old public key>", "<new public key>"]
read = ["invoices.*"]
write = []
manage = []
observe = false
```

- An entry replaces the whole principal or removes it. It names the version it
  replaces, which is the catalog offset of the entry that set it last. Of two
  concurrent edits the second therefore fails instead of undoing the first.
- A topic pattern is an exact name, or a prefix followed by `*`. Patterns never
  match names that start with `_`.
- Two keys on one principal allow rotation without a gap. A broker has one key:
  replacing it needs a restart and new client configuration.
- Admins have every right on every topic, and only they change principals.

## Rights

| Right | Allows |
| --- | --- |
| `write` | OPEN_PRODUCER, APPEND |
| `read` | SUBSCRIBE, ACK, UNSUBSCRIBE, GROUP_JOIN, GROUP_ASSIGN, GROUP_INSPECT, PROGRESS_COMMIT |
| `manage` | GROUP_DELETE; on the admin endpoint: delete group, create topic, delete topic |
| `observe` | Admin queries: broker, counters, partitions, connections, logs, topics |
| admin, only from the TOML | Everything above, and listing, setting, and removing principals |

- Any of the topic rights allows topic lookup and routing watches.
- A refused request gets NACK 3, permanent. A topic name without any right gets
  the same answer whether or not the topic exists.
- `read` covers the topic's consumer groups. GROUP_ASSIGN and PROGRESS_COMMIT
  carry a group ID, not a name, so rights per group name need more state on the
  source partition.
- Replica commands stay limited to `Kind::Broker`, which still comes from the
  configured membership.

## Where it runs

- `ozzy_proto::access` holds keys, node ID tags, patterns, and principals, and
  answers "may this node do this to this topic". Brokers, SDKs, and the admin
  protocol share it. It does no I/O. `ozzy-config` stores principals beside the
  other catalog entries.
- The dispatcher enforces. `RoutingTable::client_target` already decodes every
  client command to its partition; it also names the right the command needs.
  Shards never see a refused request.
- The dispatcher resolves a principal's rights when its link opens, and again
  when topics or principals change. A request then costs one lookup.
- The admin owner checks its own requests and logs the principal's name with
  each change. This settles the `TODO(admin-auth)` notes. The `admin` endpoint
  may then use `tcp://`.

`Admission` in the dispatcher holds who may connect and each peer's link. The
policy and each client's resolved rights go there.

## Changing access while running

- An admin sets or removes a principal through any broker's admin endpoint, with
  the console or the CLI. It takes the path of create topic: the broker appends
  an entry and answers once it applied it. The other brokers follow.
- The catalog owner gives the dispatcher, the admin owner, and the
  authenticators the new policy as one immutable snapshot.
- Clients whose principal was removed or changed in any way are disconnected.
  They reconnect under the new rules, so no old subscription survives.

Limits and failures:

- A starting broker admits no clients until it applied the catalog to the end it
  finds.
- Without a quorum, rights cannot change. A broker cut off from the other two
  keeps the rights it knew. It confirms no writes, but may still serve confirmed
  records to a client revoked meanwhile.
- Today an entry that does not decode is skipped. A skipped revocation would
  leave a client in, so an authenticated broker stops admitting clients and logs
  the entry's offset instead.

The catalog itself needs two changes:

- It exists only with `[runtime_topics]`. An authenticated deployment always has
  it.
- `ozzy expand` refuses a broker that has it. Expansion must carry the catalog
  over, or the three brokers would start without the principals.

## Kafka gateway

- The gateway is one Ozzy principal. Its key needs every right its users need,
  and `write` and `read` on `kafka-groups`.
- It authenticates Kafka clients with SASL SCRAM-SHA-256 and SCRAM-SHA-512 over
  TLS. SASL PLAIN is accepted only over TLS.
- It checks each user's rights itself, with the same patterns and code, on
  Produce, Fetch, metadata, groups, and topic administration.

## Tests

- Rights and node ID tags need no cryptography. The dispatcher trusts the tag,
  so inproc tests cover every command and right in the fast suite.
- The authenticator check is a function of key and identity, tested directly.
- A small `ipc://` and TCP layer proves the handshake: wrong server key, unknown
  client key, a node ID with another key's tag, a claimed broker ID, and a
  claimed node ID on the reader PUB.
- Rights changed while one broker is down hold there once it returns, before it
  admits a client.
- Three brokers over CURVE run an election, a repair, and a restart.

## Before relying on it

- **Throughput.** Encryption runs on OMQ's I/O threads, and a PUB encrypts each
  copy. Ozzy with CURVE has not been measured. Compare it with trusted transport
  at a fixed and at the maximum rate before documenting numbers.
- **Unauthenticated load.** OMQ holds at most 128 pending handshakes per socket,
  16 of them from one remote host, and drops each after 10 seconds. Measure what
  a flood of handshakes costs an I/O thread, and whether known clients still
  connect during one.

## Phases

| Phase | Content | Needs an OMQ release |
| --- | --- | --- |
| 1 (done) | Extract `Admission` from `Service`; no behavior change | no |
| 2 | Principals in the catalog and in `ozzy expand`, node ID tags, rights in the dispatcher and admin owner, disconnect on change | no |
| 3 | CURVE on every socket, `keygen`, key options in the SDK, bindings, console, and gateway, `tcp://` admin | yes |
| 4 | Principals in the console and the CLI | no |
| 5 | SASL, TLS, and user rights in the Kafka gateway | no |

`serve` accepts `--key` only from phase 3 on: rights without verified keys would
look like protection and give none.

## Decisions

| Question | Choice | Why |
| --- | --- | --- |
| Rights in a file per broker? | No, in the catalog | Three brokers must agree, and the console can edit them |
| Mixed deployments? | No | There are no deployments to migrate |
| Rights per consumer group? | Open; `read` covers them so far | Would need the group name checked on each source partition |
