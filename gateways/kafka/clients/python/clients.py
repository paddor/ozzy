"""Produce checked records through the Kafka gateway, then read every
partition back from its start without a consumer group.

Usage: clients.py kafka-python|confluent BOOTSTRAP TOPIC COUNT CODECS

CODECS is a comma list (none, gzip, snappy, lz4, zstd); each codec produces
COUNT records of its own numbers. A header names the client, so several runs share a
topic: each checks only its own records. confluent is librdkafka.

With OZZY_TEST_KAFKA_USER and _PASSWORD set, a client signs in over TLS and
trusts the certificate in the file OZZY_TEST_KAFKA_CA.
"""

import os
import sys
import time

DEADLINE = 120.0


def kafka_python_config(bootstrap):
    """What every kafka-python client is given."""
    config = {"bootstrap_servers": bootstrap}
    if user := os.environ.get("OZZY_TEST_KAFKA_USER"):
        config |= {
            "security_protocol": "SASL_SSL",
            "ssl_cafile": os.environ["OZZY_TEST_KAFKA_CA"],
            "sasl_mechanism": "SCRAM-SHA-256",
            "sasl_plain_username": user,
            "sasl_plain_password": os.environ["OZZY_TEST_KAFKA_PASSWORD"],
        }
    return config


def confluent_config(bootstrap):
    """What every librdkafka client is given."""
    config = {"bootstrap.servers": bootstrap}
    if user := os.environ.get("OZZY_TEST_KAFKA_USER"):
        config |= {
            "security.protocol": "SASL_SSL",
            "ssl.ca.location": os.environ["OZZY_TEST_KAFKA_CA"],
            "sasl.mechanism": "SCRAM-SHA-512",
            "sasl.username": user,
            "sasl.password": os.environ["OZZY_TEST_KAFKA_PASSWORD"],
        }
    return config


def record(n):
    """The key and value of record n. Every fifth record has no key."""
    key = None if n % 5 == 0 else f"key-{n}".encode()
    return key, f"value-{n}".encode()


class Checker:
    """Checks what a consumer reads against what was produced."""

    def __init__(self, client, want):
        self.client = client.encode()
        self.want = want
        self.seen = set()
        self.next = {}

    def done(self):
        return len(self.seen) == self.want

    def check(self, partition, offset, key, value, headers, timestamp):
        if offset < self.next.get(partition, 0):
            raise RuntimeError(f"partition {partition} went back to offset {offset}")
        self.next[partition] = offset + 1
        headers = dict(headers or [])
        if headers.get("client") != self.client:
            return
        n = int(headers["n"])
        if not 0 <= n < self.want:
            raise RuntimeError(f"partition {partition} offset {offset}: bad n {n}")
        if (key, value) != record(n):
            raise RuntimeError(f"record {n} differs: key {key!r} value {value!r}")
        if timestamp <= 0:
            raise RuntimeError(f"record {n} has no timestamp")
        if n in self.seen:
            raise RuntimeError(f"record {n} twice")
        self.seen.add(n)


def numbers(index, count):
    return range(index * count, (index + 1) * count)


def headers(client, n):
    return [("client", client.encode()), ("n", str(n).encode())]


def kafka_python(bootstrap, topic, count, codecs, deadline):
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition

    for index, codec in enumerate(codecs):
        producer = KafkaProducer(
            **kafka_python_config(bootstrap),
            acks="all",
            compression_type=None if codec == "none" else codec,
            linger_ms=5,
        )
        sent = []
        for n in numbers(index, count):
            key, value = record(n)
            sent.append(
                producer.send(
                    topic, key=key, value=value, headers=headers("kafka-python", n)
                )
            )
        producer.flush(timeout=60)
        for future in sent:
            if future.get(timeout=30).offset < 0:
                raise RuntimeError(f"produce {codec}: no offset")
        producer.close()
    consumer = KafkaConsumer(
        **kafka_python_config(bootstrap),
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    partitions = [
        TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic))
    ]
    consumer.assign(partitions)
    consumer.seek_to_beginning(*partitions)
    checked = Checker("kafka-python", count * len(codecs))
    while not checked.done():
        if time.monotonic() > deadline:
            raise RuntimeError(f"read {len(checked.seen)} of {checked.want} records")
        for read in consumer.poll(timeout_ms=500).values():
            for r in read:
                checked.check(
                    r.partition, r.offset, r.key, r.value, r.headers, r.timestamp
                )
    consumer.close()


def confluent(bootstrap, topic, count, codecs, deadline):
    from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition

    failed = []

    def delivered(error, message):
        if error is not None:
            failed.append(error)
        elif message.offset() < 0:
            failed.append("no offset")

    for index, codec in enumerate(codecs):
        producer = Producer(
            {
                **confluent_config(bootstrap),
                "acks": "all",
                "compression.type": codec,
                "linger.ms": 5,
            }
        )
        for n in numbers(index, count):
            key, value = record(n)
            while True:
                try:
                    producer.produce(
                        topic,
                        key=key,
                        value=value,
                        headers=headers("confluent", n),
                        on_delivery=delivered,
                    )
                    break
                except BufferError:
                    producer.poll(0.1)
            producer.poll(0)
        if producer.flush(60) != 0:
            raise RuntimeError(f"produce {codec}: records left unconfirmed")
        if failed:
            raise RuntimeError(f"produce {codec}: {failed[0]}")
    # librdkafka wants a group ID even for assigned partitions; nothing
    # commits under it.
    consumer = Consumer(
        {
            **confluent_config(bootstrap),
            "group.id": "group-assigned",
            "enable.auto.commit": False,
        }
    )
    metadata = consumer.list_topics(topic, timeout=10)
    partitions = sorted(metadata.topics[topic].partitions)
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions])
    checked = Checker("confluent", count * len(codecs))
    while not checked.done():
        if time.monotonic() > deadline:
            raise RuntimeError(f"read {len(checked.seen)} of {checked.want} records")
        message = consumer.poll(0.5)
        if message is None:
            continue
        if message.error() is not None:
            raise RuntimeError(f"fetch: {message.error()}")
        _, timestamp = message.timestamp()
        checked.check(
            message.partition(),
            message.offset(),
            message.key(),
            message.value(),
            message.headers(),
            timestamp,
        )
    consumer.close()


def group_of(client):
    return f"group-{client}"


def check_configs(configs):
    """Check what every client must be told of the topic, by config name."""
    segment = int(configs.get("segment.bytes") or 0)
    if configs.get("cleanup.policy") != "delete" or segment <= 0:
        raise RuntimeError(f"topic configs {configs}")


def kafka_python_group(bootstrap, topic, want, deadline):
    """Two group members read the records in turn; the second resumes where
    the first committed. The admin client sees the committed offsets, then
    deletes one and the group."""
    from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
    from kafka.admin import ConfigResource, ConfigResourceType

    group = group_of("kafka-python")
    checked = Checker("kafka-python", want)
    for until in (want // 2, want):
        member = KafkaConsumer(
            topic,
            **kafka_python_config(bootstrap),
            group_id=group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        while len(checked.seen) < until:
            if time.monotonic() > deadline:
                raise RuntimeError(f"group read {len(checked.seen)} of {until}")
            for read in member.poll(timeout_ms=500).values():
                for r in read:
                    checked.check(
                        r.partition, r.offset, r.key, r.value, r.headers, r.timestamp
                    )
        member.commit()
        member.close()
    admin = KafkaAdminClient(**kafka_python_config(bootstrap))
    listed = [listing["group_id"] for listing in admin.list_groups()]
    if group not in listed:
        raise RuntimeError(f"group not listed: {listed}")
    state = admin.describe_groups([group])[group]["group_state"]
    if state != "Empty":
        raise RuntimeError(f"group is {state} after its members left")
    offsets = admin.list_group_offsets({group: None})[group]
    seen = {
        tp.partition: kept.offset for tp, kept in offsets.items() if tp.topic == topic
    }
    if seen != checked.next:
        raise RuntimeError(f"admin sees {seen}, not {checked.next}")
    first = TopicPartition(topic, max(checked.next))
    deleted = admin.delete_group_offsets(group, [first])
    if any(error.errno != 0 for error in deleted.values()):
        raise RuntimeError(f"offset deletion failed: {deleted}")
    if first in admin.list_group_offsets({group: None})[group]:
        raise RuntimeError(f"{first} kept after its deletion")
    deleted = admin.delete_groups([group])
    if deleted != {group: "OK"}:
        raise RuntimeError(f"group deletion failed: {deleted}")
    if group in [listing["group_id"] for listing in admin.list_groups()]:
        raise RuntimeError("group listed after its deletion")
    resource = ConfigResource(ConfigResourceType.TOPIC, topic)
    described = admin.describe_configs([resource], config_filter="all")
    configs = described["topic"][topic]
    check_configs({name: config["value"] for name, config in configs.items()})
    kafka_python_topics(admin)
    admin.close()


def settled(check, failure):
    """Wait until `check` holds. The gateway that takes a change answers once
    its own broker applied it. Any gateway answers a listing, and the brokers
    beside the others follow."""
    deadline = time.monotonic() + 10
    while not check():
        if time.monotonic() > deadline:
            raise RuntimeError(failure)
        time.sleep(0.02)


def kafka_python_topics(admin):
    """Create a topic, find it listed, change its retention, give it more
    partitions, and delete it."""
    from kafka.admin import ConfigResource, ConfigResourceType
    from kafka.errors import TopicAlreadyExistsError

    name = "kafka-python-made"
    topic = {name: {"num_partitions": 2, "configs": {"retention.ms": "60000"}}}
    admin.create_topics(topic, timeout_ms=30000, wait_for_metadata=True)
    try:
        admin.create_topics(topic, timeout_ms=30000)
        raise RuntimeError("created twice")
    except TopicAlreadyExistsError:
        pass
    settled(lambda: name in admin.list_topics(), f"{name} not listed")

    def retention():
        """What is told of it, once every gateway knows the topic."""
        resource = ConfigResource(ConfigResourceType.TOPIC, name)
        described = admin.describe_configs([resource], config_filter="all")
        return described["topic"][name]["retention.ms"]["value"]

    # With each of the two requests that Kafka has for it.
    for incremental, age in [(True, "120000"), (False, "180000")]:
        change = ConfigResource(
            ConfigResourceType.TOPIC, name, configs={"retention.ms": age}
        )
        changed = admin.alter_configs([change], incremental=incremental)
        if changed != {"topic": {name: "OK"}}:
            raise RuntimeError(f"retention not changed: {changed}")
        settled(lambda: retention() == age, f"{name} keeps its retention")  # noqa: B023
    admin.create_partitions({name: 4}, timeout_ms=30000)
    settled(
        lambda: len(admin.describe_topics([name])[0]["partitions"]) == 4,
        f"{name} not described with four partitions",
    )
    admin.delete_topics([name], timeout_ms=30000)
    settled(lambda: name not in admin.list_topics(), f"{name} listed after its deletion")


def confluent_group(bootstrap, topic, want, deadline):
    """librdkafka's turn at the kafka_python_group run."""
    from confluent_kafka import (
        Consumer,
        ConsumerGroupState,
        ConsumerGroupTopicPartitions,
        TopicPartition,
    )
    from confluent_kafka.admin import AdminClient, ConfigResource, OffsetSpec

    group = group_of("confluent")
    checked = Checker("confluent", want)
    for until in (want // 2, want):
        member = Consumer(
            {
                **confluent_config(bootstrap),
                "group.id": group,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        member.subscribe([topic])
        while len(checked.seen) < until:
            if time.monotonic() > deadline:
                raise RuntimeError(f"group read {len(checked.seen)} of {until}")
            message = member.poll(0.5)
            if message is None:
                continue
            if message.error() is not None:
                raise RuntimeError(f"group fetch: {message.error()}")
            _, timestamp = message.timestamp()
            checked.check(
                message.partition(),
                message.offset(),
                message.key(),
                message.value(),
                message.headers(),
                timestamp,
            )
        member.commit(asynchronous=False)
        member.close()
    admin = AdminClient(confluent_config(bootstrap))
    listed = admin.list_consumer_groups(request_timeout=30).result()
    if group not in [listing.group_id for listing in listed.valid]:
        raise RuntimeError(f"group not listed: {listed.valid} {listed.errors}")
    described = admin.describe_consumer_groups([group], request_timeout=30)
    state = described[group].result().state
    if state != ConsumerGroupState.EMPTY:
        raise RuntimeError(f"group is {state} after its members left")
    request = [ConsumerGroupTopicPartitions(group)]
    offsets = admin.list_consumer_group_offsets(request, request_timeout=30)
    kept = offsets[group].result().topic_partitions
    seen = {tp.partition: tp.offset for tp in kept if tp.topic == topic}
    if seen != checked.next:
        raise RuntimeError(f"admin sees {seen}, not {checked.next}")
    # Lag as monitoring tools work it out: the group read to the end.
    latest = {TopicPartition(topic, p): OffsetSpec.latest() for p in seen}
    ends = admin.list_offsets(latest, request_timeout=30)
    lag = {
        tp.partition: future.result().offset - seen[tp.partition]
        for tp, future in ends.items()
    }
    if any(lag.values()):
        raise RuntimeError(f"lag {lag}")
    admin.delete_consumer_groups([group], request_timeout=30)[group].result()
    listed = admin.list_consumer_groups(request_timeout=30).result()
    if group in [listing.group_id for listing in listed.valid]:
        raise RuntimeError("group listed after its deletion")
    resource = ConfigResource("topic", topic)
    configs = admin.describe_configs([resource], request_timeout=30)[resource].result()
    check_configs({name: entry.value for name, entry in configs.items()})
    confluent_topics(admin)


def confluent_topics(admin):
    """Create a topic, find it listed, change its retention, give it more
    partitions, and delete it."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import (
        AlterConfigOpType,
        ConfigEntry,
        ConfigResource,
        NewPartitions,
        NewTopic,
    )

    name = "confluent-made"
    topic = NewTopic(name, num_partitions=2, config={"retention.ms": "60000"})
    admin.create_topics([topic], request_timeout=30)[name].result()
    try:
        admin.create_topics([topic], request_timeout=30)[name].result()
        raise RuntimeError("created twice")
    except KafkaException as failed:
        if failed.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise

    def listed():
        return admin.list_topics(timeout=30).topics

    settled(
        lambda: name in listed() and len(listed()[name].partitions) == 2,
        f"{name} not listed with two partitions",
    )

    def retention():
        """What is told of it, and whether it can change."""
        asked = ConfigResource("topic", name)
        told = admin.describe_configs([asked], request_timeout=30)[asked].result()
        return told["retention.ms"].value, not told["retention.ms"].is_read_only

    entry = ConfigEntry(
        "retention.ms", "120000", incremental_operation=AlterConfigOpType.SET
    )
    change = ConfigResource("topic", name, incremental_configs=[entry])
    admin.incremental_alter_configs([change], request_timeout=30)[change].result()
    settled(lambda: retention() == ("120000", True), f"{name} keeps its retention")
    more = NewPartitions(name, 4)
    admin.create_partitions([more], request_timeout=30)[name].result()
    settled(
        lambda: len(listed()[name].partitions) == 4,
        f"{name} not listed with four partitions",
    )
    admin.delete_topics([name], request_timeout=30)[name].result()
    settled(lambda: name not in listed(), f"{name} listed after its deletion")


ROUNDS = 3
IN_ROUND = 300


def check_committed(found):
    """Check all that is in the topic, by partition: the committed records in
    order, and nothing else."""
    for partition, values in found.items():
        want = [
            f"{r}-{n}".encode()
            for r in range(ROUNDS)
            for n in range(partition, IN_ROUND, 2)
        ]
        if values != want:
            raise RuntimeError(f"partition {partition} has {values}")


def kafka_python_transactions(bootstrap, source, deadline):
    """Records of an aborted transaction never show, those of committed ones
    once and in order, and the offsets committed with them count. A second
    producer with the ID fences the first."""
    from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.errors import InvalidProducerEpochError, ProducerFencedError
    from kafka.structs import OffsetAndMetadata

    topic = "kafka-python-transactions"
    group = group_of(topic)
    config = kafka_python_config(bootstrap)
    admin = KafkaAdminClient(**config)
    admin.create_topics(
        {topic: {"num_partitions": 2}}, timeout_ms=30000, wait_for_metadata=True
    )

    def begin():
        producer = KafkaProducer(**config, transactional_id=group)
        producer.init_transactions()
        return producer

    def send(producer, what):
        producer.begin_transaction()
        for n in range(IN_ROUND):
            producer.send(topic, value=f"{what}-{n}".encode(), partition=n % 2)
        producer.flush(timeout=60)

    first = begin()
    send(first, "aborted")
    first.abort_transaction()
    read = TopicPartition(source, 0)
    for r in range(ROUNDS):
        send(first, r)
        offsets = {read: OffsetAndMetadata(r + 1, "", -1)}
        first.send_offsets_to_transaction(offsets, group)
        first.commit_transaction()
    kept = admin.list_group_offsets({group: None})[group][read].offset
    if kept != ROUNDS:
        raise RuntimeError(f"committed offset {kept}")
    send(first, "fenced")
    second = begin()
    try:
        first.commit_transaction()
        raise RuntimeError("a fenced producer committed")
    except (ProducerFencedError, InvalidProducerEpochError):
        pass
    first.close(timeout=0)
    second.close()
    consumer = KafkaConsumer(**config, isolation_level="read_committed")
    partitions = [TopicPartition(topic, p) for p in (0, 1)]
    consumer.assign(partitions)
    consumer.seek_to_beginning(*partitions)
    ends = consumer.end_offsets(partitions)
    found = {0: [], 1: []}
    while sum(map(len, found.values())) < sum(ends.values()):
        if time.monotonic() > deadline:
            raise RuntimeError(f"read {found} of {ends}")
        for records in consumer.poll(timeout_ms=500).values():
            for r in records:
                found[r.partition].append(r.value)
    consumer.close()
    check_committed(found)
    admin.delete_groups([group])
    admin.delete_topics([topic], timeout_ms=30000)
    admin.close()


def confluent_transactions(bootstrap, source, deadline):
    """librdkafka's turn at the kafka_python_transactions run."""
    from confluent_kafka import (
        OFFSET_BEGINNING,
        Consumer,
        ConsumerGroupTopicPartitions,
        KafkaException,
        Producer,
        TopicPartition,
    )
    from confluent_kafka.admin import AdminClient, NewTopic

    topic = "confluent-transactions"
    group = group_of(topic)
    config = confluent_config(bootstrap)
    admin = AdminClient(config)
    made = NewTopic(topic, num_partitions=2)
    admin.create_topics([made], request_timeout=30)[topic].result()

    def listed():
        return admin.list_topics(timeout=30).topics

    settled(lambda: topic in listed(), f"{topic} not listed")
    member = Consumer(
        {**config, "group.id": group, "isolation.level": "read_committed"}
    )

    def begin():
        producer = Producer({**config, "transactional.id": group})
        producer.init_transactions(30)
        return producer

    def send(producer, what):
        producer.begin_transaction()
        for n in range(IN_ROUND):
            producer.produce(topic, value=f"{what}-{n}".encode(), partition=n % 2)
        if producer.flush(60) != 0:
            raise RuntimeError("records left unconfirmed")

    first = begin()
    send(first, "aborted")
    first.abort_transaction(30)
    for r in range(ROUNDS):
        send(first, r)
        offsets = [TopicPartition(source, 0, r + 1)]
        first.send_offsets_to_transaction(offsets, member.consumer_group_metadata())
        first.commit_transaction(30)
    request = [ConsumerGroupTopicPartitions(group)]
    offsets = admin.list_consumer_group_offsets(request, request_timeout=30)
    kept = [tp.offset for tp in offsets[group].result().topic_partitions]
    if kept != [ROUNDS]:
        raise RuntimeError(f"committed offsets {kept}")
    send(first, "fenced")
    second = begin()
    try:
        first.commit_transaction(30)
        raise RuntimeError("a fenced producer committed")
    except KafkaException as failed:
        if not failed.args[0].fatal():
            raise
    del first, second
    partitions = [TopicPartition(topic, p, OFFSET_BEGINNING) for p in (0, 1)]
    ends = {tp.partition: member.get_watermark_offsets(tp)[1] for tp in partitions}
    member.assign(partitions)
    found = {0: [], 1: []}
    while sum(map(len, found.values())) < sum(ends.values()):
        if time.monotonic() > deadline:
            raise RuntimeError(f"read {found} of {ends}")
        message = member.poll(0.5)
        if message is None:
            continue
        if message.error() is not None:
            raise RuntimeError(f"fetch: {message.error()}")
        found[message.partition()].append(message.value())
    member.close()
    check_committed(found)
    admin.delete_consumer_groups([group], request_timeout=30)[group].result()
    admin.delete_topics([topic], request_timeout=30)[topic].result()


def main():
    if len(sys.argv) != 6:
        print(__doc__, file=sys.stderr)
        sys.exit(2)
    client, bootstrap, topic, count, codecs = sys.argv[1:]
    run, group, transactions = {
        "kafka-python": (kafka_python, kafka_python_group, kafka_python_transactions),
        "confluent": (confluent, confluent_group, confluent_transactions),
    }[client]
    codecs = codecs.split(",")
    deadline = time.monotonic() + DEADLINE
    run(bootstrap, topic, int(count), codecs, deadline)
    total = int(count) * len(codecs)
    group(bootstrap, topic, total, deadline)
    transactions(bootstrap, topic, deadline)
    print(f"ok {client} produced={total} consumed={total} groups=ok transactions=ok")


if __name__ == "__main__":
    main()
