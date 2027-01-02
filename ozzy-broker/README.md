# ozzy-broker

The `ozzy` broker binary and its embedded Rust API. Part of
[Ozzy](https://github.com/paddor/ozzy), a broker-owned, segment-only event log
over OMQ. Install with `cargo install ozzy-broker`.

## Owns

- Provisioning: shared and local identities, volume markers, journal formats.
- Startup checks of deployment, identities, host placement, and storage.
- Serving: the transport owner, application shards with their partition
  actors, and storage device pools.
- Explicit recovery of replicated partitions.

## Commands

Every command but `quickstart` takes `--config FILE`. `ozzy --help` lists all
flags.

| Command | Does |
| --- | --- |
| `keygen --out FILE` | Create a secret key and print its public key |
| `quickstart DIR` | Provision one loopback broker in `DIR` once, then serve it; later runs serve it again. `--three` runs three brokers |
| `validate` | Check the deployment and this host's placement; writes nothing |
| `init` | Create the shared deployment identity once |
| `init-broker` | Create this broker's local store bindings once |
| `init-volumes` | Bind existing, empty device directories to this broker. One of three gets new volume IDs, and keeps its former local identity beside the new one |
| `format` | Initialize absent segment journals |
| `check` | Check existing identity and local topology; creates nothing |
| `serve` | Serve established journals; requires `--key FILE` or `--trusted-transport` |
| `recover` | Serve with explicit nonvoting recovery of selected partitions |
| `replace` | Ready a broker that lost the devices named with `--device` |
| `expand` | Turn a stopped single broker into the first of three |

`quickstart` is for trying Ozzy:

- It serves topics `orders` and `delayed`, 4 partitions each, on loopback TCP ports it
  picks, and does not authenticate clients.
- Setting up writes 160 MiB per broker. Retention keeps at most 256 MiB per partition.
- `delayed` takes delays up to an hour and 1,000,000 held records per partition.
- A directory keeps the configuration it was set up with. Remove it to get what a
  newer release adds. One with files but no `deployment.toml` is refused.

Features `lz4-transport` and `zstd-transport` serve `lz4+tcp://` and
`zstd+tcp://` endpoints.
Optional ingress and egress byte limits under `topology.omq` backpressure
aggregate broker network traffic; see the configuration keys below.

## Entry points

| Item | Use |
| --- | --- |
| `load_deployment`, `check_config` | Read the TOML; check it against identity and host |
| `initialize_identity`, `initialize_broker_identity` | Provision identities once |
| `initialize_volumes`, `format_partition_journals` | Prepare the device roots and journals of a new identity |
| `initialize_new_volumes` | The same for the device roots of an identity that had others before: one of three brokers gets new volume IDs |
| `check_volumes`, `check_mounted` | Check that the device roots hold the broker's volumes; the second finds the former identity of a disk that was not mounted |
| `load_broker_identity` | Load this broker's store bindings |
| `provision` | First start of an embedded broker in one call: derived shared identity, local identity, volumes, journals |
| `provision_replacement` | The same for a broker that lost its stores: it holds every replicated log as a nonvoting copy until `Broker::end_replacement` |
| `replace_broker` | As `provision_replacement`, with the shared identity of `check_config`, and for some devices or all |
| `Broker::start_trusted` | Serve established stores |
| `Broker::start_trusted_with_context` | Share an OMQ context with inproc SDKs |
| `Broker::start_recovering_trusted` | Serve with `RecoverySelection`s |
| `Broker::replaced`, `end_replacement` | Wait until a replacement holds everything; let it vote in new logs |
| `Broker::ready`, `shutdown`, `closed` | Wait for serving, drain, or observe failure |

## Docs

- [Getting started](https://github.com/paddor/ozzy/blob/main/GETTING_STARTED.md):
  try it, connect a program, install.
- [Operations](https://github.com/paddor/ozzy/blob/main/doc/OPERATIONS.md):
  provision, run, containers, upgrade, and recovery.
- [Project README](https://github.com/paddor/ozzy/blob/main/README.md): broker
  modes and features.
- [Configuration](https://github.com/paddor/ozzy/blob/main/ozzy-config/README.md):
  deployment keys.
- [Design](https://github.com/paddor/ozzy/blob/main/DESIGN.md): ownership and
  durability boundaries.
