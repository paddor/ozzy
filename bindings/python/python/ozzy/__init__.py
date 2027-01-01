"""Blocking producers and consumers for Ozzy, a partitioned log that brokers own.

ozzy.asyncio has the same API with coroutines. Ozzy's Rust SDK does the work in
a native extension: routing, batching, retries, gap repair, and transport.

    from ozzy import BrokerAddress, Client, ClientConfig

    config = ClientConfig([BrokerAddress(node_id, peer, data_peer)])
    with Client(config) as client:
        with client.producer("orders") as producer:
            pending = [producer.send(b"order", key=b"customer-17") for _ in range(3)]
            receipts = [record.confirmed() for record in pending]  # durable
        with client.consumer("orders") as consumer:
            record = consumer.next(timeout=5)
            checkpoint = consumer.checkpoint()  # save after processing

Calls that wait release the GIL. Their timeout is in seconds: None waits without
a limit, 0 tries once. Running out raises TimeoutError, and a negative or
non-finite one ValueError. Ctrl-C ends a wait as a timeout does.

A Producer or Consumer runs one operation at a time. A call that overlaps
another one, usually from another thread, does not queue: it raises BusyError.
Waiting for a confirmation or a flush does not occupy the producer.

Failures of the SDK or a broker raise OzzyError; ClosedError and BusyError are
subclasses. A refused argument raises ValueError or TypeError.

After os.fork(), handles of the parent raise OzzyError in the child. Create a
new client there.
"""

from collections.abc import Iterator, Sequence
from types import TracebackType
from typing import Literal, Self

from . import _native
from ._native import (
    BusyError,
    ClosedError,
    OzzyError,
    PendingRecord,
    Receipt,
    Record,
    __version__,
)
from ._types import (
    BrokerAddress,
    Checkpoint,
    ClientConfig,
    ConsumerStats,
    MessageId,
    Payload,
    destination,
    due,
    message_id,
    parts,
)

__all__ = [
    "BrokerAddress",
    "BusyError",
    "Checkpoint",
    "Client",
    "ClientConfig",
    "ClosedError",
    "Consumer",
    "ConsumerStats",
    "MessageId",
    "OzzyError",
    "Payload",
    "PendingRecord",
    "Producer",
    "Receipt",
    "Record",
    "__version__",
]


class Producer:
    """Writes records to one topic. Get it from Client.producer().

    Use it in a with statement, or call close(), which waits for what was sent.

    send() only hands a record over to the SDK, which batches it and sends it
    on, again if it has to. The record is stored once its PendingRecord is
    confirmed; until then a crash of this process can lose it.

    Records to the same partition are stored in the order they were sent. While
    a send waits for room, every other call on the producer raises BusyError.
    Waiting in flush() or for a confirmation does not occupy it.

    If brokers refuse a partition's records for good, for example because
    another process took this producer's identity over, every later send to that
    partition fails, and so do flush() and close().
    """

    def __init__(self, native: _native.Producer, config: ClientConfig) -> None:
        self._native = native
        self._config = config

    @property
    def identity(self) -> bytes:
        """Opaque 32 bytes for the identity argument of Client.producer().

        They do not change, so saving them once is enough.
        """
        return self._native.identity

    @property
    def partition_count(self) -> int:
        """Number of partitions of the topic that this producer knows.

        It grows when the topic gets more, and a key may then lead to another
        partition than before.
        """
        return self._native.partition_count

    def send(
        self,
        payload: Payload,
        *,
        key: bytes | None = None,
        partition: int | None = None,
        id: MessageId | None = None,
        due_millis: int | None = None,
        timeout: float | None = None,
    ) -> PendingRecord:
        """Send one record: copy it into the SDK's queue for its partition.

        If that queue is full, this waits for room, as long as it takes or until
        timeout seconds have passed. A full queue usually means that the brokers
        are slower than the sender, or away. The record is not stored when this
        returns; wait for that with confirmed() of the result, or with flush().
        After a TimeoutError or BusyError the record was not accepted, and will
        not be sent.

        payload is one bytes-like object, or a sequence of them for a record
        with several parts, which consumers get as the same parts.

        key sends to the partition that its hash selects, so that records with
        the same key keep their order; it is not stored with the record.
        partition names the partition, from 0 to partition_count - 1. With
        neither, the SDK picks one, and stays on it for about a batch.

        id is the record's message ID, a nonzero UUID, generated if omitted. Give
        the same one when you send an event again after an unknown outcome: a
        topic with deduplication then stores it once, if the copies come within
        its window and go to the same partition. Other topics store both.

        due_millis, an absolute Unix time in milliseconds, holds the record back
        from consumers until then; its receipt says 'scheduled'. The topic needs
        a delay configured, and the time has to be within its maximum.

        A payload over the client's limits raises ValueError. OzzyError means
        that there is no such partition, that the record or its due time is over
        the topic's or broker's limits, or that the partition refuses this
        producer for good.
        """
        return self._native.send(
            parts(payload, self._config),
            (message_id(id), due(due_millis)),
            destination(key, partition),
            timeout,
        )

    def flush(self, timeout: float | None = None) -> None:
        """Wait until every record sent before this call is confirmed.

        Batches go out on their own, so this is not needed to get records sent.
        Other threads may keep sending meanwhile. A TimeoutError stops only the
        waiting; the records still go out. OzzyError means that a partition failed
        for good, and that the outcome of its unconfirmed records is unknown.
        """
        self._native.flush(timeout)

    def close(self) -> None:
        """Refuse new records, wait for those sent, and release the producer.

        There is no time limit: with the brokers away, this waits for them. To
        bound the wait, call flush() with a timeout first. Ctrl-C gives up:
        unconfirmed records are then abandoned, and their outcome is unknown.
        OzzyError means that a record failed for good, and BusyError that a send
        still waits in another thread. Closing again does nothing.
        """
        self._native.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


class Consumer(Iterator[Record]):
    """Reads the partitions of one topic. Get it from Client.consumer().

    Use it in a with statement, or call close().

    Brokers keep no progress for it: to go on after a restart, save a
    checkpoint() and open the next consumer with it.

    It delivers each partition's records in the order of their offsets, each
    once and without a gap, also across broken connections and leader changes.
    Records of different partitions have no order between them.

    If records that come next have expired under the topic's retention, the
    consumer does not skip them: the receive raises OzzyError. After a receive
    has raised one that is not a BusyError, the consumer delivers nothing more.
    Close it and open another.

    Iterating calls next(). There is no end of the topic: after the last record
    the loop waits for new ones. While a receive or close runs, every other call
    raises BusyError.
    """

    def __init__(self, native: _native.Consumer) -> None:
        self._native = native

    def next(self, timeout: float | None = None) -> Record:
        """Wait for the next record, as long as it takes or for timeout seconds.

        A TimeoutError loses nothing: the next call goes on from there.
        """
        return self._native.next(timeout)

    def __next__(self) -> Record:
        return self._native.next(None)

    def try_next(self) -> Record | None:
        """Take a record that has arrived, without waiting for one.

        None does not mean that the topic has no more: the first calls only start
        the subscriptions, and later ones may come before the records do.
        """
        return self._native.try_next()

    def checkpoint(self) -> Checkpoint:
        """How far this consumer has delivered; also available after close().

        It counts every record handed out, whether or not it has been processed,
        so save it only when they all are.
        """
        return Checkpoint._from_native(self._native.checkpoint())

    def stats(self) -> ConsumerStats:
        """Counters since the consumer was opened; also available after close()."""
        return ConsumerStats(*self._native.stats())

    def close(self) -> None:
        """Stop reading and release the subscriptions. Closing again does nothing.

        BusyError means that a receive still waits in another thread.
        """
        self._native.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


class Client:
    """The connections to the brokers, shared by its producers and consumers.

    Creating one starts the SDK and begins connecting. That does not wait for a
    broker to answer, so a client is no proof that one is up: opening a producer
    or consumer is the first call that fails then. Connections are made again in
    the background whenever they break. An invalid configuration raises
    ValueError, and a broker host name that does not resolve OzzyError.

    Use it in a with statement, or call close(). Close its producers and
    consumers first: what is still open then fails, and the outcome of records
    that were not confirmed by then is unknown. Several threads may use a client
    at once.
    """

    def __init__(self, config: ClientConfig) -> None:
        self._config = config
        self._native = _native.Client(config._native())
        self._native.connect()

    def producer(
        self, topic: str, *, identity: bytes | None = None, takeover: bool = False
    ) -> Producer:
        """Open a producer: a new one, or one resumed from a saved identity.

        The topic has to exist. Looking it up raises OzzyError if there is none,
        no broker answers within ClientConfig.request_timeout, or the client's
        capacity is used up.

        With identity, the producer continues its retry sequences. That needs the
        same topic, not one created again under its name, and a process with that
        identity must have stopped. takeover=True has the brokers fence that
        process first, so that its later sends fail. Both ask the leader of every
        partition in turn, and wait as long as one has none. A failed takeover may
        already have fenced some partitions; repeating it is safe. Records that
        the old process did not see confirmed are not sent again by this.
        """
        return Producer(self._native.producer(topic, identity, takeover), self._config)

    def consumer(
        self,
        topic: str,
        *,
        start: Literal["earliest", "latest"] = "earliest",
        checkpoint: Checkpoint | None = None,
        partitions: Sequence[int] | None = None,
    ) -> Consumer:
        """Open a consumer at the earliest record, at the end, or at a checkpoint.

        start='earliest' reads everything the partitions still have, then new
        records. start='latest' reads only records confirmed after the consumer
        has subscribed. It subscribes to each partition with its first receive
        call, not when it is opened, so records sent between the two are skipped.
        checkpoint resumes where it was taken, and requires start='earliest'.

        partitions names the partitions to read, and a checkpoint then has to
        cover exactly these. None reads the whole topic, and also partitions it
        gets later, from their first record on; a checkpoint may then lack only
        partitions added since it was taken.

        OzzyError means that there is no such topic or partition, that the
        checkpoint does not fit, that no broker answered within
        ClientConfig.request_timeout, or that the client's capacity is used up.
        """
        return Consumer(
            self._native.consumer(
                topic,
                (
                    start,
                    None if checkpoint is None else checkpoint._native(),
                    partitions,
                ),
            )
        )

    def close(self) -> None:
        """Close the connections and stop the SDK's threads.

        Does not wait for confirmations: close the producers first. Closing again
        does nothing.
        """
        self._native.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()
