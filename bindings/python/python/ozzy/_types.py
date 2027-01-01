"""Python values and input conversion. All log behavior lives in Rust."""

from collections.abc import Sequence
from dataclasses import dataclass
from os import PathLike, fspath
from typing import Literal, NamedTuple, Self, cast
from uuid import UUID

from . import _native

type Buffer = bytes | bytearray | memoryview
type Payload = Buffer | Sequence[Buffer]
type MessageId = UUID | str


class ConsumerStats(NamedTuple):
    """How one consumer got its records, counted since it was opened.

    live_records are those the brokers published as they were stored.
    replayed_records were read from the brokers' logs: history, and what the
    consumer missed live. Their sum is all that were delivered. live_gaps counts
    the times live delivery had a gap that replay then repaired. No record is
    lost, and it is not their number.
    """

    live_records: int
    replayed_records: int
    live_gaps: int


@dataclass(frozen=True)
class BrokerAddress:
    """One broker to connect to: its identity and its two endpoints.

    All of it comes from the deployment. node_id is the nonzero UUID from the
    broker's identity file. peer is its control endpoint, for lookups,
    subscriptions, and confirmations. data_peer is the one for records that are
    sent or replayed, and not the same. The endpoint's scheme selects transport
    compression, for example tcp:// or lz4+tcp://. public_key is the key the
    broker has to prove. Either every broker has one and the client a key_file,
    or neither.
    """

    node_id: UUID | str
    peer: str
    data_peer: str
    public_key: str | None = None


@dataclass(frozen=True)
class ClientConfig:
    """Brokers and bounds of one client, shared by every handle it opens.

    brokers are the sole broker, or all three of a quorum deployment.

    Room for handles. The client reserves enough for max_producers producers and
    max_consumers consumers that each use all of max_partitions at once, so
    handles on smaller topics leave room for more of them. Opening one beyond
    that raises OzzyError; closing one makes room again. max_partitions counts
    the partitions of all topics the client uses while it is open, together with
    those the topics may get later. A topic that does not fit cannot be opened.

    Bounds of records, in uncompressed bytes. max_record_bytes bounds one record,
    all parts together; a larger one raises ValueError. max_packet_bytes bounds
    the payload of one request sent or frame received, and a record has to fit.
    max_records and max_parts bound one request, which holds a batch of records
    for one partition, so max_parts also bounds one record. At most 2048 records
    are used. A batch of small records is full at 64 KiB or at one of these, so low
    values cost throughput. reader_max_records and reader_max_parts bound a
    received frame. They do not depend on the former: brokers may put records of
    several requests into one frame. The brokers have limits of their own, and a
    record above theirs fails its send.

    reader_queue_messages (1 to 64) is how many published frames are held per
    partition until the application takes them. A consumer that is further behind
    loses nothing: it reads on from the brokers' logs.

    request_timeout, in seconds, is how long one request to a broker may take,
    such as looking up the topic when a handle opens. It does not limit sending,
    confirmations, or receiving, which go on once the brokers are back.

    compression is how producers pack their batches, which the brokers also store
    that way: 'lz4', 'zstd' (experimental), or 'raw'. Consumers read all of them.
    Use 'raw' over lz4+tcp:// endpoints, which compress on their own.

    owner_threads (1 to 64) is the number of Rust SDK threads. Partition writers
    take them in turn; reads and control stay on the first.

    key_file names this client's secret key file, which `ozzy keygen` creates. A
    deployment with keys needs it, with a public_key on every broker.

    Nothing is checked here. Creating a client raises ValueError, OverflowError,
    or OzzyError for a configuration that is invalid or does not fit together.
    """

    brokers: Sequence[BrokerAddress]
    max_partitions: int = 16
    max_producers: int = 1
    max_consumers: int = 1
    max_packet_bytes: int = 1024 * 1024
    max_record_bytes: int = 64 * 1024
    max_records: int = 1024
    max_parts: int = 2048
    request_timeout: float = 5.0
    compression: Literal["lz4", "zstd", "raw"] = "lz4"
    reader_queue_messages: int = 32
    reader_max_records: int = 2048
    reader_max_parts: int = 2048
    owner_threads: int = 1
    key_file: str | PathLike[str] | None = None

    def _native(self) -> _native.Config:
        return _native.Config(
            [
                (UUID(str(b.node_id)).bytes, b.peer, b.data_peer, b.public_key)
                for b in self.brokers
            ],
            (
                self.max_packet_bytes,
                self.max_record_bytes,
                self.max_records,
                self.max_parts,
                self.reader_max_records,
                self.reader_max_parts,
            ),
            (
                self.max_partitions,
                self.max_producers,
                self.max_consumers,
                self.reader_queue_messages,
            ),
            (
                self.request_timeout,
                self.compression,
                self.owner_threads,
                None if self.key_file is None else fspath(self.key_file),
            ),
        )


@dataclass(frozen=True)
class Checkpoint:
    """How far a Consumer has delivered, for an application to keep its progress.

    topic_id is the topic's UUID. positions has a pair for every partition the
    consumer reads: its number, and the offset of its first undelivered record.
    Ozzy does not store it. Save it once every record delivered before it is
    processed, and pass an equal one to Client.consumer() to resume. Records
    processed after the last saved checkpoint are delivered again after a crash.

    A topic deleted and created again under the same name refuses it. It does not
    hold records back from retention: if the next record of a partition has
    expired meanwhile, reading fails rather than skipping ahead.
    """

    topic_id: str
    positions: tuple[tuple[int, int], ...]

    @classmethod
    def _from_native(cls, value: _native.Checkpoint) -> Self:
        return cls(value.topic_id, tuple(value.positions))

    def _native(self) -> _native.Checkpoint:
        return _native.Checkpoint(UUID(self.topic_id).bytes, self.positions)


def parts(payload: Payload, config: ClientConfig) -> Payload:
    """Validate shape and size. Rust copies each buffer once during send."""
    if isinstance(payload, bytes):
        if config.max_parts < 1 or len(payload) > config.max_record_bytes:
            raise ValueError("payload exceeds client limits")
        return payload
    values: Sequence[Buffer]
    if isinstance(payload, (bytearray, memoryview)):
        single = True
        values = (payload,)
    elif isinstance(payload, Sequence) and not isinstance(payload, str):
        single = False
        values = cast(Sequence[Buffer], payload)
    else:
        raise TypeError("payload must be bytes or a sequence of byte parts")
    if not 1 <= len(values) <= config.max_parts:
        raise ValueError("payload must contain between 1 and max_parts parts")
    size = 0
    for value in values:
        if not isinstance(value, (bytes, bytearray, memoryview)):
            raise TypeError("each payload part must be bytes-like")
        size += value.nbytes if isinstance(value, memoryview) else len(value)
    if size > config.max_record_bytes:
        raise ValueError("payload exceeds max_record_bytes")
    return payload if single else tuple(values)


def message_id(value: MessageId | None) -> bytes | None:
    """Convert a UUID or UUID string to its 16 bytes; None stays None."""
    if value is None:
        return None
    return value.bytes if isinstance(value, UUID) else UUID(value).bytes


def due(value: int | None) -> int | None:
    """Check an absolute Unix due time in milliseconds; None stays None."""
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError("due_millis must be an int")
    if not 0 <= value < 2**64:
        raise ValueError("due_millis must fit an unsigned 64-bit integer")
    return value


def destination(
    key: bytes | None, partition: int | None
) -> tuple[bytes | None, int | None]:
    """Check a routing key or exact partition; at most one may be given."""
    if key is not None and not isinstance(key, bytes):
        raise TypeError("key must be bytes")
    if key is not None and partition is not None:
        raise ValueError("key and partition are mutually exclusive")
    return key, partition
