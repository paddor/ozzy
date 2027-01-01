"""The API of ozzy as coroutines, over the same Rust SDK.

    from ozzy.asyncio import Client

    async with Client(config) as client:
        async with await client.producer("orders") as producer:
            pending = [await producer.send(b"order", partition=0) for _ in range(3)]
            receipts = await asyncio.gather(*(p.confirmed() for p in pending))
        async with await client.consumer("orders") as consumer:
            async for record in consumer:
                ...

ClientConfig, Checkpoint, Record, Receipt, and the exceptions are those of ozzy.

Methods take no timeout: use asyncio.timeout(). Canceling a send, a receive, or a
wait for a confirmation or flush is always safe. The send was not accepted, the
next receive goes on with the same record, and records already sent still go out.
Canceling the close of a producer abandons its unconfirmed records.

A handle runs one operation at a time, as in ozzy. Await each send before the next:
with asyncio.gather() over sends, one that has to wait makes the others raise
BusyError. Gather the confirmations instead.

A send with room, a receive with a record at hand, and a known confirmation return
without yielding to the event loop. A long loop over them should now and then
await asyncio.sleep(0) to let other tasks run.
"""

from collections.abc import AsyncIterator, Sequence
from types import TracebackType
from typing import Literal, Self

from . import Checkpoint, ClientConfig, ConsumerStats, Receipt, Record, _native
from ._types import MessageId, Payload, destination, due, message_id, parts


class PendingRecord:
    """A record that was sent, and the way to learn that it is stored.

    The SDK sends it whether anyone asks or not: dropping this object or canceling
    a wait withdraws nothing. It stays usable after its producer is closed, and
    several tasks may wait for it.
    """

    __slots__ = ("_native",)

    def __init__(self, native: _native.PendingRecord) -> None:
        self._native = native

    @property
    def topic_id(self) -> str:
        """UUID of the topic. One created again under the same name has another."""
        return self._native.topic_id

    @property
    def partition(self) -> int:
        """Partition the record goes to. It does not change on retries."""
        return self._native.partition

    @property
    def sequence(self) -> int:
        """Number by which the brokers recognize a retry of this record.

        It counts per producer and partition, and is not the record's offset:
        that comes with the receipt.
        """
        return self._native.sequence

    async def confirmed(self) -> Receipt:
        """Wait until the record is stored durably: by the sole broker, or two of three.

        The SDK retries through broken connections and leader changes for as long
        as it takes, so this waits without a limit while the brokers are away.
        Canceling it stops only this wait. OzzyError means that the record failed
        for good; it may be stored nevertheless.

        Waiting for each record before sending the next makes a batch of every
        record. Send several first, and then wait for them.
        """
        receipt = self._native.try_confirmed()
        if receipt is not None:
            return receipt
        return await self._native.aconfirmed()

    def try_confirmed(self) -> Receipt | None:
        """The receipt, or None while the record is not confirmed yet.

        Raises OzzyError if the record failed for good; it may be stored
        nevertheless.
        """
        return self._native.try_confirmed()


class Producer:
    """Writes records to one topic, as ozzy.Producer does.

    Get it from Client.producer(), and use it in an async with statement or await
    close(). While a send waits for room, every other call on the producer raises
    BusyError. Waiting in flush() or for a confirmation does not occupy it.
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

    async def send(
        self,
        payload: Payload,
        *,
        key: bytes | None = None,
        partition: int | None = None,
        id: MessageId | None = None,
        due_millis: int | None = None,
    ) -> PendingRecord:
        """Send one record: copy it into the SDK's queue for its partition.

        If that queue is full, this waits for room, as long as it takes. The record
        is not stored when this returns; wait for that with confirmed() of the
        result, or with flush(). If it is canceled or raises BusyError, the record
        was not accepted, and will not be sent.

        The arguments and the other exceptions are those of ozzy.Producer.send().
        """
        body = parts(payload, self._config)
        identity = (message_id(id), due(due_millis))
        route = destination(key, partition)
        pending = self._native.try_send(body, identity, route)
        if pending is None:
            # TODO: Under backpressure the probe copies the payload into a
            # record and asend copies it again. Hand the probe's record over.
            pending = await self._native.asend(body, identity, route)
        return PendingRecord(pending)

    async def flush(self) -> None:
        """Wait until every record sent before this call is confirmed.

        Other tasks may keep sending meanwhile. Canceling it stops only the
        waiting; the records still go out. OzzyError means that a partition failed
        for good, and that the outcome of its unconfirmed records is unknown.
        """
        await self._native.aflush()

    async def close(self) -> None:
        """Refuse new records, wait for those sent, and release the producer.

        There is no time limit: with the brokers away, this waits for them.
        Canceling it gives up: unconfirmed records are then abandoned, their
        outcome is unknown, and the producer stays closed. To bound the wait
        without that, bound a flush() first. Closing again does nothing.
        """
        await self._native.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()


class Consumer(AsyncIterator[Record]):
    """Reads the partitions of one topic, as ozzy.Consumer does.

    Get it from Client.consumer(), and use it in an async with statement or await
    close(). Order, checkpoints, and failures are those of ozzy.Consumer. An async
    for loop does not end by itself: after the last record it waits for new ones.
    While a receive or close waits, every other call raises BusyError.
    """

    def __init__(self, native: _native.Consumer) -> None:
        self._native = native

    async def next(self) -> Record:
        """Wait for the next record, as long as it takes.

        Canceling it loses nothing: the next call goes on from there.
        """
        record = self._native.try_next()
        if record is not None:
            return record
        return await self._native.anext()

    __anext__ = next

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

    async def close(self) -> None:
        """Stop reading and release the subscriptions. Closing again does nothing.

        BusyError means that a receive still waits in another task; cancel it
        first.
        """
        await self._native.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()


class Client:
    """The connections to the brokers, shared by its producers and consumers.

    Open it with async with Client(config), or with await Client.connect(config)
    and close() later. Until then, opening a handle raises ClosedError.

    Connecting does not wait for a broker to answer, so a client is no proof that
    one is up: opening a producer or consumer is the first call that fails then.
    Connections are made again in the background whenever they break.

    Close its producers and consumers first: what is still open then fails, and
    the outcome of records that were not confirmed by then is unknown.
    """

    def __init__(self, config: ClientConfig) -> None:
        self._config = config
        self._native = _native.Client(config._native())

    @classmethod
    async def connect(cls, config: ClientConfig) -> Self:
        """Create and connect a client; await close() on it when done.

        Raises ValueError if the configuration is invalid, and OzzyError if a
        broker's host name does not resolve.
        """
        client = cls(config)
        await client._native.aconnect()
        return client

    async def producer(
        self, topic: str, *, identity: bytes | None = None, takeover: bool = False
    ) -> Producer:
        """Open a producer: a new one, or one resumed from a saved identity.

        The arguments and exceptions are those of ozzy.Client.producer(). A failed
        or canceled takeover may already have fenced some partitions.
        """
        return Producer(
            await self._native.aproducer(topic, identity, takeover), self._config
        )

    async def consumer(
        self,
        topic: str,
        *,
        start: Literal["earliest", "latest"] = "earliest",
        checkpoint: Checkpoint | None = None,
        partitions: Sequence[int] | None = None,
    ) -> Consumer:
        """Open a consumer at the earliest record, at the end, or at a checkpoint.

        The arguments and exceptions are those of ozzy.Client.consumer(). The
        consumer subscribes with its first receive call, so start='latest' skips
        records sent between opening it and that.
        """
        return Consumer(
            await self._native.aconsumer(
                topic,
                (
                    start,
                    None if checkpoint is None else checkpoint._native(),
                    partitions,
                ),
            )
        )

    async def close(self) -> None:
        """Close the connections and stop the SDK's threads.

        Does not wait for confirmations: close the producers first. Closing again
        does nothing.
        """
        await self._native.aclose()

    async def __aenter__(self) -> Self:
        await self._native.aconnect()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()
