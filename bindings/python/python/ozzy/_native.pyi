from collections.abc import Coroutine, Sequence
from typing import Any, Self, final

type _Buffer = bytes | bytearray | memoryview

__version__: str
__all__ = [
    "BusyError",
    "Checkpoint",
    "Client",
    "ClosedError",
    "Config",
    "Consumer",
    "OzzyError",
    "PendingRecord",
    "Producer",
    "Receipt",
    "Record",
    "__version__",
]

class OzzyError(Exception):
    """Rust SDK failure. An unknown write outcome must be resolved using record
    identity."""

class ClosedError(OzzyError):
    """Operation on a closed handle."""

class BusyError(OzzyError):
    """Another asynchronous operation exclusively leases this handle."""

@final
class Config:
    def __new__(
        cls,
        brokers: Sequence[tuple[bytes, str, str, str | None]],
        bounds: tuple[int, int, int, int, int, int],
        capacity: tuple[int, int, int, int],
        client: tuple[float, str, int, str | None],
    ) -> Self: ...

@final
class Client:
    def __new__(cls, config: Config) -> Self: ...
    def connect(self) -> None: ...
    def aconnect(self) -> Coroutine[Any, Any, None]: ...
    def producer(
        self, topic: str, identity: bytes | None = None, takeover: bool = False
    ) -> Producer: ...
    def aproducer(
        self, topic: str, identity: bytes | None = None, takeover: bool = False
    ) -> Coroutine[Any, Any, Producer]: ...
    def consumer(
        self, topic: str, options: tuple[str, Checkpoint | None, Sequence[int] | None]
    ) -> Consumer: ...
    def aconsumer(
        self, topic: str, options: tuple[str, Checkpoint | None, Sequence[int] | None]
    ) -> Coroutine[Any, Any, Consumer]: ...
    def close(self) -> None: ...
    def aclose(self) -> Coroutine[Any, Any, None]: ...

@final
class Producer:
    @property
    def identity(self) -> bytes: ...
    @property
    def partition_count(self) -> int: ...
    def send(
        self,
        parts: _Buffer | Sequence[_Buffer],
        identity: tuple[bytes | None, int | None],
        destination: tuple[bytes | None, int | None],
        timeout: float | None = None,
    ) -> PendingRecord: ...
    def asend(
        self,
        parts: _Buffer | Sequence[_Buffer],
        identity: tuple[bytes | None, int | None],
        destination: tuple[bytes | None, int | None],
    ) -> Coroutine[Any, Any, PendingRecord]: ...
    def try_send(
        self,
        parts: _Buffer | Sequence[_Buffer],
        identity: tuple[bytes | None, int | None],
        destination: tuple[bytes | None, int | None],
    ) -> PendingRecord | None: ...
    def flush(self, timeout: float | None = None) -> None: ...
    def aflush(self) -> Coroutine[Any, Any, None]: ...
    def close(self) -> None: ...
    def aclose(self) -> Coroutine[Any, Any, None]: ...

@final
class PendingRecord:
    """A record that was sent, and the way to learn that it is stored.

    The SDK sends it whether anyone asks or not: dropping this object or canceling a
    wait withdraws nothing. It may be used from several threads at once, and after its
    producer is closed.
    """

    @property
    def topic_id(self) -> str:
        """UUID of the topic. One created again under the same name has another."""
    @property
    def partition(self) -> int:
        """Partition the record goes to. It does not change on retries."""
    @property
    def sequence(self) -> int:
        """Number by which the brokers recognize a retry of this record.

        It counts per producer and partition, and is not the record's offset: that comes
        with the receipt.
        """
    def confirmed(self, timeout: float | None = None) -> Receipt:
        """Wait until the record is stored durably: by the sole broker, or two of three.

        The SDK retries through broken connections and leader changes for as long as it
        takes, so this waits without a limit while the brokers are away. After timeout
        seconds it raises `TimeoutError`, which stops only this wait. `OzzyError` means
        that the record failed for good; it may be stored nevertheless.

        Waiting for each record before sending the next makes a batch of every record.
        Send several first, and then wait for them.
        """
    def aconfirmed(self) -> Coroutine[Any, Any, Receipt]:
        """As `confirmed()`, for asyncio. Canceling it stops only this wait."""
    def try_confirmed(self) -> Receipt | None:
        """The receipt, or None while the record is not confirmed yet.

        Raises `OzzyError` if the record failed for good; it may be stored nevertheless.
        """

@final
class Consumer:
    def next(self, timeout: float | None = None) -> Record: ...
    def anext(self) -> Coroutine[Any, Any, Record]: ...
    def try_next(self) -> Record | None: ...
    def checkpoint(self) -> Checkpoint: ...
    def stats(self) -> tuple[int, int, int]: ...
    def close(self) -> None: ...
    def aclose(self) -> Coroutine[Any, Any, None]: ...

@final
class Checkpoint:
    def __new__(cls, topic_id: bytes, positions: Sequence[tuple[int, int]]) -> Self: ...
    @property
    def topic_id(self) -> str: ...
    @property
    def positions(self) -> list[tuple[int, int]]: ...

@final
class Record:
    """One record from a consumer. Partition and offset together say where it is.

    Its payload is a copy, so keeping a record does not occupy the SDK's receive
    buffers, and it stays valid after the consumer is closed.
    """

    @property
    def topic_id(self) -> str:
        """UUID of the topic. One created again under the same name has another."""
    @property
    def partition(self) -> int:
        """Partition the record is stored in."""
    @property
    def incarnation(self) -> str:
        """UUID of this creation of the partition."""
    @property
    def offset(self) -> int:
        """Position of the record in its partition, counted from zero over all
        producers.
        """
    @property
    def message_id(self) -> str:
        """Message ID the producer gave the record, or the SDK generated.

        The same event sent twice has one ID, so it can serve to recognize a repeat.
        """
    @property
    def parts(self) -> tuple[bytes, ...]:
        """The payload's parts, as they were sent: one for a plain `bytes` payload."""

@final
class Receipt:
    """Proof that a record is stored, and where.

    It says nothing about consumers: they may get the record later, or more than once
    after a restart.
    """

    @property
    def topic_id(self) -> str:
        """UUID of the topic. One created again under the same name has another."""
    @property
    def partition(self) -> int:
        """Partition the record is stored in."""
    @property
    def incarnation(self) -> str:
        """UUID of this creation of the partition."""
    @property
    def offset(self) -> int:
        """Position of the record in its partition, as `Record.offset` of a consumer.

        For a `scheduled` record it is the schedule sequence instead; the record gets
        its offset when it is released.
        """
    @property
    def message_id(self) -> str:
        """Message ID of the record: the one sent with it, or the one generated."""
    @property
    def producer_id(self) -> str:
        """UUID of the producer that sent the record."""
    @property
    def producer_epoch(self) -> int:
        """Generation of the producer on this partition. A takeover advances it."""
    @property
    def owner_epoch(self) -> int:
        """Ownership fence of the partition that the record was sent under.

        It does not change with the partition's leader.
        """
    @property
    def sequence(self) -> int:
        """The record's `PendingRecord.sequence`."""
    @property
    def disposition(self) -> str:
        """What the brokers did with the record.

        `stored`: it is a new record. `duplicate`: it was not stored again, as the
        partition has one with the same message ID, whose offset this receipt has; only
        on a topic with deduplication, and within its window. `scheduled`: it is stored,
        but held back from consumers until its due time.
        """
    @property
    def policy(self) -> str:
        """Which copies were durable when the record was confirmed.

        `local_durable`: that of the only broker, without failover. `quorum_durable`:
        those of two of the three brokers.
        """
