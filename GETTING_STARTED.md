# Getting started

Needs Linux and Rust 1.93 or newer. Run every command from the repository root.

## Try it

Run each command in its own terminal:

```bash
cargo run --release -p ozzy-broker -- quickstart tmp/try
cargo run --release -p ozzy-ui -- --config tmp/try/deployment.toml --broker local
cargo run --release -p ozzy-broker --example ozzy_demo -- \
  --config tmp/try/deployment.toml --broker local --identity tmp/try/shared.identity
```

1. `quickstart` sets up a broker in `tmp/try` and serves topics `orders` and
   `delayed`. Ctrl-C stops it, and the same command starts it again with its
   records.
2. `ozzy-tui` shows the broker live.
3. `ozzy_demo` writes 100 records a second and reads them as a consumer group.

To start over, remove `tmp/try`. Any local user can connect to this broker: it does
not ask for a key.

## Write and read from your program

With the broker from above running, follow "Try it" of the
[Python](bindings/python/README.md#try-it) or [Java](bindings/java/README.md#try-it)
SDK, or start from the [Rust SDK](ozzy/README.md#connect).

Kafka clients work too. This serves them beside the broker, on the address that
`quickstart` printed:

```bash
cargo run --release -p ozzy-kafka -- --config tmp/try/deployment.toml \
  --identity tmp/try/shared.identity --broker local --trusted-transport
```

The [Kafka gateway](gateways/kafka/README.md) says what they can use.

## Try three brokers

```bash
cargo run --release -p ozzy-broker -- quickstart tmp/try-three --three
cargo run --release -p ozzy-ui -- --config tmp/try-three/deployment.toml
```

Kill the broker process that the Overview screen names. The other two go on, and it
starts again 15 seconds later. For the demo, use the files in `tmp/try-three` and
`--broker broker-0`.

## Try delayed delivery

Add `--topic delayed --due-secs 10` to the demo's command. Each record is confirmed at
once and reaches readers 10 seconds later. The demo prints how late they were.
Your own topics need the [delay keys](ozzy-config/README.md#delay).

## Install

```bash
cargo install --locked ozzy-broker ozzy-ui
```

This installs `ozzy`, `ozzy-admin`, and `ozzy-tui`. From a checkout, use
`cargo install --locked --path ozzy-broker`, and the same for `ozzy-ui`. Compressed
endpoints need `--features lz4-transport` or `--features zstd-transport` on the
broker.

## Next

- [Operations](doc/OPERATIONS.md): run one broker or three for real, with keys, as a
  service or in a container; upgrade, replace, and repair them.
- [Configuration keys](ozzy-config/README.md): every key and its default.
- [Overview](doc/OVERVIEW.md): the terms, and how a record flows.
