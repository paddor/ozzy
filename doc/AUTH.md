# Authentication and authorization

Status: built; [Before relying on it](#before-relying-on-it) lists what is not
measured yet. The contracts are in the pages that own them. This page has the
design and its reasons.

With `--trusted-transport` every endpoint is open: the network is trusted, and a
node ID is a claim. This page says how clients, brokers, and admins prove who
they are instead, and what each may do.

## Goals

- Clients, brokers, and admins authenticate with keys. Traffic is encrypted.
- Each client gets rights per topic. A client without a right learns nothing
  from a topic's name, not even whether the topic exists.
- Fail closed. A deployment is either trusted or authenticated, never mixed.
- No new client commands, and no per-record cost beyond encryption. Only the
  admin endpoint gets new requests.

Not covered:

- Records at rest.
- A compromised broker. Brokers trust each other.
- Clients that write to the same topic. They can disturb each other, for
  example by taking over a producer ID they know.
- Clients of one principal, or of several, that use up `limits.max_clients`.
  Only the places kept for admins and brokers stay free.
- Clients that know a partition's group ID. They can tell whether the partition
  still exists.

## Transport: CURVE

OMQ's CURVE mechanism authenticates both ends by Curve25519 key and encrypts
every frame. Ozzy adds no cryptography of its own.

| Socket | Role | Connects to |
| --- | --- | --- |
| Broker PEER between brokers | server for binds, client for broker dials | brokers with a higher node ID |
| Broker control PEER, data PEER, reader PUB, follower PUB, admin PEER | server | - |
| Broker repair PEER, follower SUB | client | one broker each |
| SDK control PEER, data PEER | client | every broker |
| SDK reader SUB | client | one broker each |
| Admin client PEER | client | one broker |

- OMQ sets the mechanism per socket, and a CURVE client names one server key.
  Two rows need more: the PEER between brokers binds and dials, and the SDK
  PEERs dial brokers with different keys.
- An addition to OMQ covers both: a connect that names the server key of that one
  connection, an endpoint override like `connect_with_compression_options`. It
  must refuse a socket without CURVE. OMQ decides per socket whether a message
  may be framed before it reaches the connection that encrypts, so a CURVE
  connection on another socket could send plaintext.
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
- The file holds the secret key in Z85 on a line of its own. Lines that start
  with `#` are comments. Loading a file that its group or others can access
  fails.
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
groups = []
observe = false
gateway = false
password = ""
```

- An entry replaces the whole principal or removes it. It names the version it
  replaces, which is the catalog offset of the entry that set it last. Of two
  concurrent edits the second therefore fails instead of undoing the first.
- A topic pattern is an exact name, or a prefix followed by `*`. Patterns never
  match names that start with `_`. Only their exact names match `kafka-groups` and
  `kafka-transactions`: whoever writes those topics changes the groups and
  transactions of every Kafka user.
- Two keys on one principal allow rotation without a gap. A broker has one key:
  replacing it needs a restart and new client configuration.
- Admins have every right on every topic, and only they change principals.
- `password` keeps what SCRAM needs to check a Kafka user's password: a salt,
  the iterations, and two hashes for each of SHA-256 and SHA-512. The password
  cannot be read back, but can be guessed offline by whoever has these. Only
  admins and gateways get them.

## Rights

Rights, the commands each allows, and the refusal are in
[RUNTIME.md](RUNTIME.md#rights).

- Replica commands need a configured broker's node ID, which CURVE proves.
- Open: `read` covers the topic's consumer groups of SDK clients. GROUP_ASSIGN
  and PROGRESS_COMMIT carry a group ID, not a name, so rights per group name need
  more state on the source partition.

## Where it runs

- `ozzy_proto::access` holds keys, node ID tags, patterns, principals, and the
  policy that says who holds a key and what the holder may do. Brokers, SDKs,
  and the admin protocol share it. It does no I/O.
- `Admission` in the dispatcher holds the policy it applied last and the holder
  each client acts for. A command costs the lookup of its partition's topic and
  one pass over the holder's patterns.
- The admin owner checks its own requests and names the holder in the log line of
  each change.
- The authenticator of each socket reads the same policy.

## Changing access while running

- An admin sets or removes a principal through any broker's admin endpoint. It
  takes the path of create topic: the broker appends an entry and answers once it
  applied it. The other brokers follow.
- [RUNTIME.md](RUNTIME.md#principals) says how brokers apply the entries, and
  what happens to clients whose rights changed.

Limits and failures:

- A starting broker admits only brokers and admins until it applied the catalog
  to the end it finds.
- Without a quorum, rights cannot change. A broker cut off from the other two
  keeps the rights it knew. It confirms no writes, but may still serve confirmed
  records to a client revoked meanwhile.
- Such a broker does not list the principals. A Kafka gateway beside it
  therefore lets its users go after a while, instead of trusting an old list.
- A skipped revocation would leave a client in. After an entry that does not
  decode, an authenticated broker admits only brokers and admins. An admin can
  reset the principals and set them again.
- While a deployment trusts its network, any client may write to `__catalog`,
  principals included. They count once the brokers get keys, so a deployment
  that ran without starts with a reset.
- `ozzy expand` carries the principals over: the new brokers take the catalog
  from the old one, and know no principal before that. See
  [expanding](REPLICATION.md#expanding-a-single-broker).

## Kafka gateway

- Kafka clients have no CURVE. They sign in with SASL over TLS as a principal
  with a password. [The gateway's README](../gateways/kafka/README.md#users) has
  the contract.
- To the brokers, all its users are the gateway's own principal. That one needs
  every right a user needs. The gateway checks each user's rights itself, with
  the same patterns and code.
- The gateway follows the principals through its broker's admin endpoint, once a
  second. The flag `gateway` allows it that and nothing else. An SDK consumer of
  `__catalog` would learn of changes sooner, but would repeat the catalog
  owner's work and its rules in a second program.
- A gateway that is broken into has the rights of all its users and the hashes
  of their passwords.

## Tests

- Rights and node ID tags need no cryptography. The dispatcher trusts the tag,
  so inproc tests cover every command and right in the fast suite. The simulator
  alone may serve keys without CURVE.
- The authenticator check is a function of key and identity, tested directly.
- A small `ipc://` and TCP layer proves the handshake: wrong server key, unknown
  client key, a node ID with another key's tag, a claimed broker ID, and a
  claimed node ID on the reader PUB.
- Rights changed while one broker is down hold there once it returns, before it
  admits a client.
- Three brokers over CURVE run an election, a repair, and a restart.

## What encryption costs

Encryption runs on OMQ's I/O threads, and a PUB encrypts each copy. Measured on
2026-12-29 with one broker on an i4i.4xlarge, clients on a c6i.4xlarge, 12
partitions, six writers, six readers, LZ4 batches, and two I/O threads:

| Records | Without | With CURVE |
| --- | --- | --- |
| 1 KiB, 100,000/s, median time to a reader | 2.74 ms | 2.90 ms |
| 128 B, as fast as possible, written | 5.1 M/s | 5.4 M/s |
| 1 KiB, as fast as possible, written | 2.66 M/s | 2.57 M/s |
| 8 KiB, as fast as possible, written | 0.465 M/s | 0.427 M/s |

At a fixed rate the broker needs no more CPU than the measurements vary. At full
rate both I/O threads are busy with 1 KiB and larger records, and readers fall
behind: they got 1.65 M/s of the 1 KiB records and 0.145 M/s of the 8 KiB ones.
With `omq.io_threads = 4` they got 2.26 and 0.326 M/s. Raise it when the threads
`ozzy/omq/IO/N` are busy.

## Before relying on it

- **Unauthenticated load.** OMQ holds at most 128 pending handshakes per socket,
  16 of them from one remote host, and drops each after 10 seconds. Measure what
  a flood of handshakes costs an I/O thread, and whether known clients still
  connect during one.

## Phases

| Phase | Content | Needs the OMQ addition |
| --- | --- | --- |
| 1 (done) | Extract `Admission` from `Service`; no behavior change | no |
| 2 (done) | Principals in the catalog and in `ozzy expand`, node ID tags, rights in the dispatcher and admin owner, disconnect on change | no |
| 3a (done) | CURVE on every socket, `keygen`, `serve --key`, keys in the Rust SDK and its admin client | yes |
| 3b (done) | Key options in the bindings, console, and gateway, `tcp://` admin | no |
| 4 (done) | Principals in the console and in `ozzy-admin` | no |
| 5 (done) | SASL, TLS, and user rights in the Kafka gateway | no |

## Decisions

| Question | Choice | Why |
| --- | --- | --- |
| Rights in a file per broker? | No, in the catalog | Three brokers must agree, and the console can edit them |
| Mixed deployments? | No | There are no deployments to migrate |
| Rights per consumer group? | For Kafka users: `groups` patterns. Open for SDK clients; `read` covers them so far | A gateway sees each group's name. Brokers would need it checked on each source partition |
| Kafka users apart from principals? | No | One list, one set of rights, and one way to change them |
| SASL without TLS? | No | PLAIN would show the password, and nothing after SCRAM would be protected |
