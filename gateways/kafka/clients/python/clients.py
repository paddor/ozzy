"""Produce checked records through the Kafka gateway, then read every
partition back from its start without a consumer group.

Usage: clients.py kafka-python|confluent BOOTSTRAP TOPIC COUNT CODECS

CODECS is a comma list (none, gzip, snappy, lz4, zstd); each codec produces
COUNT records of its own numbers. A header names the client, so several runs share a
topic: each checks only its own records. confluent is librdkafka.
"""

import sys
import time

DEADLINE = 120.0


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
            bootstrap_servers=bootstrap,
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
        bootstrap_servers=bootstrap,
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
                "bootstrap.servers": bootstrap,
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
            "bootstrap.servers": bootstrap,
            "group.id": "ozzy-kafka-clients",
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


def main():
    if len(sys.argv) != 6:
        print(__doc__, file=sys.stderr)
        sys.exit(2)
    client, bootstrap, topic, count, codecs = sys.argv[1:]
    run = {"kafka-python": kafka_python, "confluent": confluent}[client]
    codecs = codecs.split(",")
    run(bootstrap, topic, int(count), codecs, time.monotonic() + DEADLINE)
    total = int(count) * len(codecs)
    print(f"ok {client} produced={total} consumed={total}")


if __name__ == "__main__":
    main()
