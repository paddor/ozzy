# Samples

What each release leaves on the devices of its brokers. A test opens every
sample with the brokers of the current tree and finds all of it: records small
and large, a record still held, message IDs for deduplication, a consumer group's
progress, a created topic and a deleted one, and a principal.

A directory holds one release: `single.gz` is a single broker, `three.gz` a
cluster. Each file is one line of JSON with the identities and the paths, then
the bytes of every file up to its last that is not zero
(`zcat single.gz | head -1`).

`messages.txt`, from 0.18.0 on, has the release's
[protocol version](../../doc/PROTOCOL.md#versions) and one encoded example of every
message and every part that programs read from each other. A test compares it with
what the current tree writes, as long as that has the same protocol version.

## Write one

Each release after 0.16.2 needs a sample. Once the version is raised,
`this_release_has_a_sample` fails until it has one:

```sh
OZZY_WRITE_SAMPLE=0.17.0 cargo nextest run -p ozzy-sim --features broker \
  -E 'test(samples::)'
```

Name the version of the release, and commit the directory with the release. A
sample never changes afterwards.

## When a message differs

`messages_changed_only_with_the_protocol_version` names it. Programs of that release
cannot read what this tree writes, so raise `ozzy_proto::VERSION`, unless it is
already higher than that of the last release. A new message that older programs never
get, or refuse in a way the sender expects, goes into `ADDED` in
`ozzy-sim/tests/broker/samples/messages.rs` instead.

## When one no longer opens

A change of a format on disk broke it. Either let the brokers read the old
format too, or decide that this release cannot follow the old one. In the second
case delete the samples that no longer open, and say so in `CHANGELOG.md`.
Indexes need neither: brokers build them again from the segments.
