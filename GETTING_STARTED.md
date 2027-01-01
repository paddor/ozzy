# Getting started

This page tries Ozzy in three commands, then builds the broker, provisions
storage, and runs one broker, a container, or three brokers. Then connect
applications with the [Rust SDK](ozzy/README.md).

Requires Linux, Rust 1.93 or newer, and bash. Run every command from the
repository root.

## Try it

Run each command in its own terminal:

```bash
cargo run --release -p ozzy-broker -- quickstart tmp/try
cargo run --release -p ozzy-ui -- --config tmp/try/deployment.toml --broker local
cargo run --release -p ozzy-broker --example ozzy_demo -- \
  --config tmp/try/deployment.toml --broker local --identity tmp/try/shared.identity
```

1. `quickstart` provisions broker `local` in `tmp/try` with the steps below,
   then serves topics `orders` and `delayed` (4 partitions each) on loopback
   TCP ports it picks. Formatting writes 160 MiB; retention keeps at most
   256 MiB per partition.
2. `ozzy-tui` shows the broker. Keys and screens: [ozzy-ui](ozzy-ui/README.md).
3. `ozzy_demo` writes 100 records a second (`--rate`) and reads them as a
   member of group `workers`. It stops on Ctrl-C or when you delete the group
   on the console's Groups screen.

- `quickstart tmp/try-three --three` runs three brokers in processes of their
  own; name `broker-0` instead of `local` to the demo, and no `--broker` to
  `ozzy-tui`. Kill the broker process that the Overview screen names: the other
  two go on, and it starts again 15 s later. Formatting writes 160 MiB per
  broker.
- Ctrl-C stops the broker. Run the same `quickstart` command to restart it;
  it serves the existing stores and never formats again.
- A directory with files but no `deployment.toml` is refused. Remove
  `tmp/try` to start over.
- Like `serve --trusted-transport`, it does not authenticate clients: any
  local user can connect.

## Try Kafka clients

`quickstart` prints the command that serves Kafka clients beside its broker,
and the address to give them:

```bash
cargo run --release -p ozzy-kafka -- --config tmp/try/deployment.toml \
  --identity tmp/try/shared.identity --broker local --trusted-transport
```

- Any Kafka client then reads and writes `orders`, creates topics, and joins
  consumer groups. What it may use: [Kafka gateway](gateways/kafka/README.md).
- With `--three`, start one gateway for each of `broker-0`, `broker-1`, and
  `broker-2`. Each broker has its own address: `kafka` in `deployment.toml`.
- A directory provisioned before quickstart had a Kafka address does not have
  one. Remove it and run `quickstart` again.

## Try delayed delivery

Topic `delayed` takes records with a due time. With the quickstart broker
running:

```bash
cargo run --release -p ozzy-broker --example ozzy_demo -- \
  --config tmp/try/deployment.toml --broker local --identity tmp/try/shared.identity \
  --topic delayed --due-secs 10
```

- Each record is due 10 seconds after it is written. The broker confirms it
  at once, and readers get it at its due time.
- Each second, the demo prints how late records arrived after their due
  time: p50, p99, and max.
- The topic allows delays up to an hour and holds up to 1,000,000 records per
  partition. Past that, producers back off until records are released.
- A `tmp/try` provisioned before topic `delayed` existed does not have it.
  Remove `tmp/try` and run `quickstart` again.
- For your own topics, see [delay keys](ozzy-config/README.md#delay).

## Build

```bash
cargo install --locked --path ozzy-broker
cargo install --locked --path ozzy-ui
```

- This installs `ozzy`, `ozzy-admin`, and `ozzy-tui` into `~/.cargo/bin`.
- To serve compressed endpoints, add `--features lz4-transport` or
  `--features zstd-transport` to the broker install.

## Start a single durable broker

The sample [`container.toml`](ozzy-broker/container.toml) defines broker
`laptop` on loopback ports and topic `orders`. This stores data under
`tmp/ozzy-single`.

```bash
ozzy_dir="$PWD/tmp/ozzy-single"
mkdir -p "$ozzy_dir/data"
sed "s|/ozzy/data|$ozzy_dir/data|" ozzy-broker/container.toml > "$ozzy_dir/deployment.toml"
ozzy() { command ozzy --config "$ozzy_dir/deployment.toml" "$@"; }

ozzy validate --broker laptop
ozzy init --identity "$ozzy_dir/shared.identity"
for step in init-broker init-volumes format; do
  ozzy "$step" --broker laptop --identity "$ozzy_dir/shared.identity" \
    --local-identity "$ozzy_dir/local.identity"
done
ozzy serve --broker laptop --identity "$ozzy_dir/shared.identity" \
  --local-identity "$ozzy_dir/local.identity" --trusted-transport
```

- Provision once. To restart, run only `serve` with the same configuration and
  identity files.
- Ctrl-C (SIGINT) or SIGTERM drains journals, sockets, and storage workers,
  then exits.
- `format` writes zeros over one segment file (`segment_bytes`) per
  partition, so the samples write several GiB once.

## Commands

`--config FILE` goes before the subcommand.

| Command | What it does |
| --- | --- |
| `keygen --out FILE` | Creates a secret key in a new file and prints its public key. Takes no `--config` |
| `validate` | Checks the configuration and this host's resources; writes nothing |
| `init` | Creates the shared deployment identity; copy the same file to every broker |
| `init-broker` | Creates this broker's local identity (store bindings) |
| `init-volumes` | Binds existing device root directories to this broker; one of three gets new volumes in its local identity |
| `format` | Creates absent partition journals on this broker's shards, nonvoting on a new broker of an expansion |
| `expand` | Turns a stopped single broker into the first of three ([expand](#expand-a-single-broker)) |
| `replace` | Makes one of three brokers ready to serve after it lost some or all of its disks ([replace](#replace-a-broker-or-a-disk)) |
| `check` | Checks identities and placement; opens no stores |
| `serve` | Opens existing stores and serves |
| `recover` | Serves with selected partitions in nonvoting recovery |

| Flags | Commands |
| --- | --- |
| `--broker NAME` | All but `keygen` and `init` |
| `--identity FILE` | All but `keygen` and `validate` |
| `--local-identity FILE` | `init-broker`, `init-volumes`, `format`, `expand`, `replace`, `serve`, `recover`; optional for `check` |
| `--key FILE` or `--trusted-transport` | One is required for `serve` and `recover` |

- Initialization refuses existing state.
- `serve` refuses missing or damaged stores and never creates them.
- Keep the shared and local identity files with the persistent data. Only
  `init-volumes` and `replace` change the local one, and only `expand` the shared
  one.
- Mount every disk before `init-volumes`. It keeps the former local identity
  beside the new one, and the broker's error says how to get back to it if a
  disk was not mounted.
- `--trusted-transport` states that the network is already trusted. Client IDs
  are admission identities; they do not authenticate clients.
- `--key` serves a deployment whose brokers have public keys.

## Authenticate with keys

Every broker, admin, and client has a key pair. The deployment names the public
keys of brokers and admins. Each process reads its own secret key from a file.

1. Run `ozzy keygen --out broker-0.key` on each broker, and `ozzy keygen --out
   admin.key` for yourself. Each prints a public key.
2. Add the public keys to the deployment configuration, the same on every
   broker:

   ```toml
   [brokers.broker-0]
   public_key = "<printed by keygen>"

   [admins.ops]
   keys = ["<printed by keygen>"]
   ```

3. Serve with `--key broker-0.key` instead of `--trusted-transport`. If the
   deployment ran with `--trusted-transport` before, remove what clients may have
   put in its catalog, before clients can reach the brokers:

   ```bash
   ozzy-admin --config deployment.toml --broker broker-0 --key admin.key \
     reset-principals --yes
   ```

4. For each client, run `ozzy keygen` where it runs, and give its public key
   rights:

   ```bash
   ozzy-admin --config deployment.toml --broker broker-0 --key admin.key \
     set-principal billing --public-key '<printed by keygen>' \
     --read 'invoices.*' --write audit
   ```

   `ozzy_demo --key FILE` writes and reads with such a key. It needs `--read`
   and `--write` on `orders`, and `--group workers`.

5. For Kafka clients, give each user a password instead of a key. The
   [Kafka gateway](gateways/kafka/README.md#users) signs users in over TLS.

- Either every broker has a `public_key`, or none has.
- Endpoints must be plain `tcp://` or `ipc://`. All traffic is encrypted.
- With keys, the `admin` endpoint may use `tcp://` too.
- `ozzy-admin`, `ozzy-tui`, and `ozzy-kafka` take `--key FILE`. The Java and
  Python bindings take the client's key file and the public key of each broker.
- Only an admin can list and change principals: with `ozzy-admin`, on the
  Principals screen of `ozzy-tui`, or with `ozzy::admin` in Rust. A change
  reaches every broker and takes effect at once.
- [Rights](doc/RUNTIME.md#rights) says what `read`, `write`, `manage`, and
  `observe` allow.
- A client that times out may have the wrong key. The brokers then log its public
  key: `refused a connection from 10.0.0.5 with key ...: no broker, admin, or
  principal has that key`. They log a broker too whose `public_key` is another
  one in their configuration.

## Build and run a container

Requires Podman. Install the broker first ([Build](#build)), with a toolchain compatible with
Debian 13 (the image base). The image holds only the server; data lives in a
bind mount.

```bash
ozzy_image="$PWD/tmp/ozzy-image"
ozzy_container_dir="$PWD/tmp/ozzy-container"
mkdir -p "$ozzy_image" "$ozzy_container_dir/data"
cp "$(command -v ozzy)" "$ozzy_image/"
cp ozzy-broker/container.toml "$ozzy_container_dir/deployment.toml"
podman build -f ozzy-broker/Containerfile -t localhost/ozzy:dev "$ozzy_image"
ozzy_container() {
  podman run --rm --network host --userns keep-id \
    -v "$ozzy_container_dir:/ozzy" localhost/ozzy:dev \
    --config /ozzy/deployment.toml "$@"
}

ozzy_container init --identity /ozzy/shared.identity
for step in init-broker init-volumes format; do
  ozzy_container "$step" --broker laptop --identity /ozzy/shared.identity \
    --local-identity /ozzy/local.identity
done
ozzy_container serve --broker laptop --identity /ozzy/shared.identity \
  --local-identity /ozzy/local.identity --trusted-transport
```

- To restart, run only the last command.
- `--network host` keeps the sample's loopback endpoints.
- `--userns keep-id` keeps bind-mount file ownership.

## Run three brokers

The sample [`three.toml`](ozzy-broker/three.toml) defines `broker-0`,
`broker-1`, and `broker-2` on loopback, and topic `orders` with six partitions
in disk quorum mode. Provision once:

```bash
ozzy_dir="$PWD/tmp/ozzy-three"
mkdir -p "$ozzy_dir"/broker-{0,1,2}
sed "s|/var/tmp/ozzy-three|$ozzy_dir|g" ozzy-broker/three.toml > "$ozzy_dir/deployment.toml"
ozzy_three() { command ozzy --config "$ozzy_dir/deployment.toml" "$@"; }
ozzy_three init --identity "$ozzy_dir/shared.identity"
for n in 0 1 2; do
  for step in init-broker init-volumes format; do
    ozzy_three "$step" --broker "broker-$n" --identity "$ozzy_dir/shared.identity" \
      --local-identity "$ozzy_dir/broker-$n.identity"
  done
done
```

Run one process per broker. Repeat this for `broker-1` and `broker-2`:

```bash
ozzy_three serve --broker broker-0 --identity "$ozzy_dir/shared.identity" \
  --local-identity "$ozzy_dir/broker-0.identity" --trusted-transport
```

- Every broker needs its own `peer`, `data_peer`, `reader_pub`, `broker_peer`, and
  `follower_pub` endpoint. Only the other brokers use the last two. For separate
  hosts, edit the endpoints and device roots.
- All brokers share one `shared.identity`. Each keeps its own local identity
  and stores.
- Writes confirm while two of the three brokers are up.
- Keep broker clocks in sync, for example with NTP. A broker over 1 s from the
  others warns in its log and pauses delayed release, age retention, and producer
  idle expiry until its clock is fixed. A paused leader holds due records and
  makes producers of new scheduled records retry. See the
  [clock guard](doc/REPLICATION.md#clock-guard).

## Run a broker as a service

With systemd, a unit such as `/etc/systemd/system/ozzy.service` starts the broker
at boot and again after a failure. Provision it first, as user `ozzy`:

```ini
[Unit]
Description=Ozzy broker
Wants=network-online.target
After=network-online.target
RequiresMountsFor=/var/lib/ozzy

[Service]
User=ozzy
ExecStart=/usr/local/bin/ozzy --config /etc/ozzy/deployment.toml serve \
  --broker broker-0 --identity /etc/ozzy/shared.identity \
  --local-identity /var/lib/ozzy/local.identity --key /etc/ozzy/broker-0.key
Restart=on-failure
RestartSec=5
LimitNOFILE=524288
NoNewPrivileges=yes
ProtectSystem=full

[Install]
WantedBy=multi-user.target
```

- Name every device root in `RequiresMountsFor`. The broker does not start with
  a disk that is not mounted.
- `systemctl stop` sends SIGTERM, on which the broker hands its partitions to the
  other two for up to 5 seconds, and finishes its writes. Stop one broker at a
  time. It leads its partitions again a minute after it is back. On a busy disk,
  `ozzy-admin drain` first gives the partitions more time.
- The broker needs [about 5000 open files](doc/RUNTIME.md#deployment-configuration)
  with the defaults, more with several storage controllers or many clients.

## Expand a single broker

A single durable broker can become the first of three brokers. Its stores
stay, and the two new brokers copy its history. This is one way: the three
never go back to one.

1. Stop the single broker.
2. Write a three-broker configuration: keep the broker's entry and every
   topic unchanged, add two brokers, set `mode = "three"`, give every broker
   a `broker_peer` and a `follower_pub` endpoint, and name the old broker in
   `expanded_from`:

   ```toml
   [cluster]
   mode = "three"
   expanded_from = "laptop"
   ```

3. Expand the old broker. This converts its stores, then replaces
   `shared.identity` with the three-broker identity:

   ```bash
   ozzy() { command ozzy --config "$ozzy_dir/three.toml" "$@"; }
   ozzy expand --broker laptop --identity "$ozzy_dir/shared.identity" \
     --local-identity "$ozzy_dir/local.identity"
   ```

4. Copy `shared.identity` to the new brokers. Provision each with
   `init-broker`, `init-volumes`, and `format`. A new broker of an expansion
   formats its partitions as nonvoting copies, which take the old broker's
   history when it serves.
5. Run `serve` on all three.

- Topics created at run time and principals stay. Give the three brokers a
  `[runtime_topics]` with room for those topics. `expand`
  refuses a broker that holds runtime logs of an embedder.
- A stopped or failed `expand` leaves stores that `serve` refuses in either
  mode. Run `expand` again to finish it. A failed check changes nothing.
- `format` refuses the old broker, and a new broker that already served.
  Replace their lost stores as on any broker of three.
- Reads of the old records start as soon as one new broker asks for its
  copy. Writes wait until one new broker holds the history, then confirm by
  disk quorum.
- The new broker that has a partition's history first leads it, so one of them
  may lead most. Leaders spread a minute after both caught up.
- Restart clients with the three-broker configuration. Their links to the
  single broker fail once it serves as one of three.
- See [expanding a single broker](doc/REPLICATION.md#expanding-a-single-broker).

## Watch a deployment

`ozzy-tui` shows every broker and what is wrong with the deployment, live in the
terminal. `ozzy-admin status` prints the same once, for monitoring:

```bash
ozzy-tui --config "$ozzy_dir/deployment.toml"
ozzy-admin --config "$ozzy_dir/deployment.toml" status
```

- The samples give each broker an `admin` endpoint in the local IPC namespace, so
  run them on the brokers' host with the same config.
- Brokers with keys may have `tcp://` admin endpoints, which other hosts reach.
  Add `--key ops.key`.
- `--broker broker-0` asks only that one.

Each broker writes its log to stderr, for example into the journal of systemd or
to `podman logs`. `ozzy-tui` shows the last 64 messages of every broker.

Keys, screens, and commands: [ozzy-ui](ozzy-ui/README.md).

## Upgrade

`ozzy --version` prints the release and its protocol version, for example
`ozzy 1.2.3 (protocol 1)`. So do `ozzy-tui`, `ozzy-admin`, and `ozzy-kafka`. The
[changelog](CHANGELOG.md) says when a release has a new protocol version.

With the same protocol version, upgrade while clients write and read:

1. Replace the brokers one at a time, as for
   [maintenance](ozzy-ui/README.md#stop-a-broker-for-maintenance): drain it, stop
   it, start the new program with the same files, and wait until nothing is wrong.
2. Replace clients, gateways, and consoles when you like, also before the brokers.

`ozzy-admin status` shows the release of each broker.

With another protocol version, old and new programs do not understand each other:

1. Stop the clients and the gateways, then all brokers.
2. Start the new programs with the same files. They find every record.

A program that is left behind says so: brokers log it, and clients end with an error
that names both protocol versions. Releases up to 0.18.0 do not. Their clients wait,
or fail with another error.

There is no way back: an older release may refuse what a newer one wrote. Copy the
stores of a stopped deployment first if you may need it.

## Replace a broker or a disk

When one of three brokers lost a disk, all disks, or its host, the other two keep
serving. They have all its records, and it takes them from there.

1. Make sure nothing serves the broker's old disks again.
2. On a new host, put the configuration, a copy of `shared.identity`, and the
   broker's key file. It needs the old addresses, or new endpoints in the
   configuration of every broker and client.
3. Mount every device and create its root. Those to replace have to be empty.
4. Make the broker ready, then serve it as usual. Name each lost device as the
   configuration does, here `ssd`:

   ```bash
   ozzy_three replace --broker broker-0 --identity "$ozzy_dir/shared.identity" \
     --local-identity "$ozzy_dir/broker-0.identity" --device ssd
   ozzy_three serve --broker broker-0 --identity "$ozzy_dir/shared.identity" \
     --local-identity "$ozzy_dir/broker-0.identity" --trusted-transport
   ```

- Until it has the records of a partition, it does not vote there. A second
  broker that stops meanwhile stops the partition.
- `ozzy-tui` and `ozzy-admin status` show how many partitions are left. The
  broker logs when it has everything again. Until then both other brokers have to
  run.
- It may restart in between. `serve` goes on where it stopped.
- The stores on the other devices stay as they are. If one of those is empty,
  `replace` changes nothing: its disk may only not be mounted.
- The broker refuses a replaced disk that comes back later. Its stores are out of
  date.
- A broker that lost its local identity lost all its devices. Empty and name each.
- The other two may refuse a broker that replaced only some of its devices and log
  that it "lost some stores and kept others, which are not the ones known here".
  Then empty all its devices, and name all of them in one `replace` command. One
  after the other does not help.
- If the key file is lost too, create another with `keygen`, and set its
  `public_key` in the configuration of every broker and client. Restart the other
  two brokers one at a time; writes wait meanwhile.
- A single broker cannot be replaced. Nobody else has its records.

How it stays safe: [replacing a broker](doc/REPLICATION.md#replacing-a-broker).

## Recover a partition

In three-broker mode, start a broker with `recover` instead of `serve` when one
of its partition stores is lost or must stop voting. After the loss of a disk,
[replace it](#replace-a-broker-or-a-disk) instead.

```bash
ozzy_three recover --broker broker-0 --identity "$ozzy_dir/shared.identity" \
  --local-identity "$ozzy_dir/broker-0.identity" --trusted-transport \
  --quarantine orders/0
```

| Flag | Use when |
| --- | --- |
| `--replace TOPIC/PARTITION` | The partition directory is absent |
| `--quarantine TOPIC/PARTITION` | The store exists but must lose its vote, for example after storage damage |
| `--resume TOPIC/PARTITION` | An earlier recovery did not finish; `serve` does the same |
| `--resume-full TOPIC/PARTITION` | An earlier recovery did not finish; forces a full history transfer |

- Repeat flags to select several partitions, each at most once.
- Recovery needs both other brokers running.
- Selected partitions stay nonvoting until recovery completes.
- The broker serves everything else meanwhile, and these partitions once they
  have recovered. From the next start on use `serve`, also if it stopped before.
- A broker with a damaged or missing store does not start. Its message names the
  partition and the command to use. If a store is too damaged for `--quarantine`,
  move its directory away and use `--replace`.
- A running broker finds damage only with a
  [storage check](doc/STORAGE.md#storage-check), which
  `[brokers.NAME.devices.DEVICE.check]` turns on. It logs the damaged partition,
  and `ozzy-tui` shows it. Restart that broker with `recover --quarantine` while
  the other two are healthy.
- `recover` knows only the topics of the configuration. For one that was created
  at run time, start with `serve`: its error names the directory of the damaged
  store. Move that directory away, and `serve` takes the partition from the other
  two brokers.
- `--quarantine` keeps the old files until it has the new ones. If the device
  clearly has no room for both, the broker does not start, says how much it
  needs, and leaves the partition as it was. Add that space, or move the old
  directory away and use `--replace`, as below.
- If the space runs out later, because the log of the others is longer or
  something else takes it, the copy waits for room without a vote and says so.
  The broker serves everything else.
- Single-broker partitions cannot recover.

### A copy without room to catch up

`ozzy-tui` and `ozzy-admin status` may say that a broker `has no room to catch
up` on a partition. Its copy fell so far behind that the other two removed what
it needs next. It has to take their whole log, and keeps its old one until it has
that. Until then the partition runs on the other two brokers.

- The device needs free space for the partition's largest log, which is
  `retention.max_bytes` if set, and to spare two more segments, 72 MiB, and
  96 bytes for each of the topic's `deduplication.max_entries`.
- The waiting copy frees nothing by itself, however long it waits.
- Add that space, or free it on the device. The copy tries again every 8 to 16
  seconds. The broker need not restart.

If there is no way to get that much, give up the old log first. This needs space
for one log only. Never do it on two brokers at once: a recovery needs both
others in normal operation. If two of three copies are gone, neither recovers,
and the partition stops for good.

1. Check that both other brokers run and that `ozzy-admin status` names no other
   problem with this partition. They have the only copies from step 4 until the
   recovery ends.
2. Compare the size of the directory
   `<device root>/topics/orders/partitions/0` for `orders/0` on all three
   brokers, for example with `du -sh`. What it takes on the largest of the
   others, and the same spare space as above, must fit into the free space and
   what it takes here. If it does not, the copy waits for room afterwards too,
   and then without a vote.
3. Stop the broker that has no room.
4. On that broker, and no other, remove the directory of this one partition.
5. Start the broker with `recover --replace orders/0` in place of `serve`. From
   the next start on use `serve` again.
6. Wait until the Replication screen of `ozzy-tui` shows the copy as `follower`.
   Only then stop another broker, or do the same for a copy on another one.

## Next

- [Configuration keys](ozzy-config/README.md): every key, its default, and the
  validation rules.
- [Deployment configuration](doc/RUNTIME.md#deployment-configuration): what
  endpoints, limits, shards, and devices do at runtime.
- [Storage](doc/STORAGE.md) and [replication](doc/REPLICATION.md): what
  survives a crash and how recovery works.
