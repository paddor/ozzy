package io.ozzy;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Writes records to one topic. {@link #send(byte[], SendOptions) send} only hands a record over to
 * the SDK, which batches it and sends it on, again if it has to. The record is stored once its
 * {@link PendingRecord} is confirmed; until then a crash of this process can lose it.
 *
 * <p>Records to the same partition are stored in the order they were sent. While a send waits for
 * room, every other call on the producer throws {@link BusyException}. Waiting for a {@link
 * #flush()} or a confirmation does not occupy it. Use try-with-resources, as {@link #close()} waits
 * for what was sent.
 *
 * <p>If brokers refuse a partition's records for good, for example because another process took
 * this producer's identity over, every later send to that partition fails, and so do flush and
 * close.
 */
public final class Producer implements AutoCloseable {
    final NativeResource resource;
    private final ClientConfig config;

    Producer(long pointer, ClientConfig config) {
        this.config = config;
        resource = new NativeResource(pointer);
    }

    /**
     * Opaque identity for {@link Client#producer(String, byte[], boolean)}. It does not change, so
     * saving it once is enough.
     *
     * @return the 32-byte resume identity
     */
    public byte[] identity() {
        long pointer = resource.enter();
        try {
            return Native.identity(pointer);
        } finally {
            resource.exit();
        }
    }

    /**
     * Number of partitions of the topic that this producer knows. It grows when the topic gets
     * more, and a key may then lead to another partition than before.
     *
     * @return the topic's partition count
     */
    public int partitionCount() {
        long pointer = resource.enter();
        try {
            return (int) Native.inspect(pointer, 0)[0];
        } finally {
            resource.exit();
        }
    }

    /**
     * {@link #send(byte[], SendOptions)} to a partition that the SDK picks.
     *
     * @param body record bytes
     * @return an observer of the admitted record
     */
    public PendingRecord send(byte[] body) {
        return send(body, SendOptions.AUTOMATIC);
    }

    /**
     * Send one record: copy it into the SDK's queue for its partition. If that queue is full, or
     * the producer's {@linkplain ClientConfig.Batching#pendingBytes() unconfirmed bytes} are used
     * up, this waits for room, as long as it takes. A full queue usually means that the brokers are
     * slower than the sender, or away.
     *
     * <p>The record is not stored when this returns. An interrupted send was not accepted, and will
     * not be sent.
     *
     * @param body record bytes, copied; the array may be reused at once
     * @param options destination, message ID, and due time
     * @return an observer of the admitted record
     * @throws IllegalArgumentException if the record is larger than the client's {@linkplain
     *     ClientConfig.Limits limits}
     * @throws BusyException if another send is waiting; the record was not accepted
     * @throws ClosedException if the producer is closed or closing
     * @throws OzzyException if the partition does not exist, the record or its due time is over the
     *     topic's or broker's limits, or the partition refuses this producer for good
     */
    public PendingRecord send(byte[] body, SendOptions options) {
        return send(ByteBuffer.wrap(body), options);
    }

    /**
     * {@link #send(byte[], SendOptions)} of a buffer's remaining bytes, to a partition that the SDK
     * picks.
     *
     * @param body buffer whose remaining bytes form the record
     * @return an observer of the admitted record
     */
    public PendingRecord send(ByteBuffer body) {
        return send(body, SendOptions.AUTOMATIC);
    }

    /**
     * {@link #send(List, SendOptions)} to a partition that the SDK picks.
     *
     * @param parts at least one part, in order
     * @return an observer of the admitted record
     */
    public PendingRecord send(List<ByteBuffer> parts) {
        return send(parts, SendOptions.AUTOMATIC);
    }

    /**
     * {@link #send(byte[], SendOptions)} of a buffer's remaining bytes, heap or direct. They are
     * copied, and the buffer's position does not change.
     *
     * @param body buffer whose remaining bytes form the record
     * @param options destination, message ID, and due time
     * @return an observer of the admitted record
     */
    public PendingRecord send(ByteBuffer body, SendOptions options) {
        Object result = submit(body, options);
        if (result instanceof PendingRecord pending) return pending;
        @SuppressWarnings("unchecked")
        var future = (CompletableFuture<PendingRecord>) result;
        return NativeFuture.await(future);
    }

    /**
     * {@link #send(byte[], SendOptions)} of one record with several parts. Consumers get the same
     * parts, empty ones included.
     *
     * @param parts at least one part, in order; copied without changing positions
     * @param options destination, message ID, and due time
     * @return an observer of the admitted record
     */
    public PendingRecord send(List<ByteBuffer> parts, SendOptions options) {
        return NativeFuture.await(sendAsync(parts, options));
    }

    /**
     * {@link #sendAsync(byte[], SendOptions)} to a partition that the SDK picks.
     *
     * @param body record bytes
     * @return a future that completes once the record is admitted
     */
    public CompletableFuture<PendingRecord> sendAsync(byte[] body) {
        return sendAsync(body, SendOptions.AUTOMATIC);
    }

    /**
     * {@link #send(byte[], SendOptions)} without blocking. With room in the queue the returned
     * future is complete already. Otherwise it completes once there is room, and no other send may
     * start before that: wait for it, or cancel it, which withdraws the record.
     *
     * <p>The future's completion does not mean that the record is stored; see {@link
     * PendingRecord#confirmedAsync()}.
     *
     * @param body record bytes, copied; the array may be reused at once
     * @param options destination, message ID, and due time
     * @return a future that completes once the record is admitted
     */
    public CompletableFuture<PendingRecord> sendAsync(byte[] body, SendOptions options) {
        return sendAsync(ByteBuffer.wrap(body), options);
    }

    /**
     * {@link #sendAsync(ByteBuffer, SendOptions)} to a partition that the SDK picks.
     *
     * @param body buffer whose remaining bytes form the record
     * @return a future that completes once the record is admitted
     */
    public CompletableFuture<PendingRecord> sendAsync(ByteBuffer body) {
        return sendAsync(body, SendOptions.AUTOMATIC);
    }

    /**
     * {@link #sendAsync(List, SendOptions)} to a partition that the SDK picks.
     *
     * @param parts at least one part, in order
     * @return a future that completes once the record is admitted
     */
    public CompletableFuture<PendingRecord> sendAsync(List<ByteBuffer> parts) {
        return sendAsync(parts, SendOptions.AUTOMATIC);
    }

    /**
     * {@link #sendAsync(byte[], SendOptions)} of a buffer's remaining bytes. They are copied before
     * this returns, and the buffer's position does not change.
     *
     * @param body buffer whose remaining bytes form the record
     * @param options destination, message ID, and due time
     * @return a future that completes once the record is admitted
     */
    public CompletableFuture<PendingRecord> sendAsync(ByteBuffer body, SendOptions options) {
        Object result = submit(body, options);
        if (result instanceof PendingRecord pending)
            return CompletableFuture.completedFuture(pending);
        @SuppressWarnings("unchecked")
        var future = (CompletableFuture<PendingRecord>) result;
        return future;
    }

    private Object submit(ByteBuffer body, SendOptions options) {
        Objects.requireNonNull(body);
        Objects.requireNonNull(options);
        if (body.remaining() > config.limits().recordBytes())
            throw new IllegalArgumentException("record exceeds client limits");
        resource.enter();
        try {
            PendingRecord pending = Fast.send(resource, body, options);
            if (pending != null) {
                resource.exit();
                return pending;
            }
        } catch (Throwable error) {
            resource.exit();
            throw error;
        }
        byte[][] parts;
        try {
            parts = new byte[][] {copy(body)};
        } catch (Throwable error) {
            resource.exit();
            throw error;
        }
        return NativeFuture.leased(
                resource,
                3,
                null,
                new long[] {options.route(), options.due},
                parts,
                options.key,
                ids(options),
                null,
                null);
    }

    /**
     * {@link #sendAsync(byte[], SendOptions)} of one record with several parts.
     *
     * @param parts at least one part, in order; copied before this returns
     * @param options destination, message ID, and due time
     * @return a future that completes once the record is admitted
     */
    public CompletableFuture<PendingRecord> sendAsync(List<ByteBuffer> parts, SendOptions options) {
        Objects.requireNonNull(parts);
        Objects.requireNonNull(options);
        if (parts.isEmpty() || parts.size() > config.limits().parts())
            throw new IllegalArgumentException("invalid part count");
        long total = 0;
        for (ByteBuffer part : parts) total += Objects.requireNonNull(part).remaining();
        if (total > config.limits().recordBytes())
            throw new IllegalArgumentException("record exceeds client limits");
        resource.enter();
        byte[][] data;
        try {
            PendingRecord pending = Fast.sendParts(resource, parts, (int) total, options);
            if (pending != null) {
                resource.exit();
                return CompletableFuture.completedFuture(pending);
            }
            data = parts.stream().map(Producer::copy).toArray(byte[][]::new);
        } catch (Throwable error) {
            resource.exit();
            throw error;
        }
        return NativeFuture.leased(
                resource,
                3,
                null,
                new long[] {options.route(), options.due},
                data,
                options.key,
                ids(options),
                null,
                null);
    }

    private static byte[] copy(ByteBuffer body) {
        byte[] copy = new byte[body.remaining()];
        body.duplicate().get(copy);
        return copy;
    }

    private static long[] ids(SendOptions options) {
        return options.id == null
                ? null
                : new long[] {
                    options.id.getMostSignificantBits(), options.id.getLeastSignificantBits()
                };
    }

    /**
     * Wait until every record sent before this call is confirmed. It waits as long as the brokers
     * take. Batches go out on their own, so this is not needed to get records sent.
     *
     * @throws OzzyException if a partition failed for good; the outcome of its unconfirmed records
     *     is unknown
     */
    public void flush() {
        NativeFuture.await(flushAsync());
    }

    /**
     * {@link #flush()} without blocking. Sends may go on while it waits; it covers only the records
     * before it. Canceling it stops the waiting and nothing else.
     *
     * @return a future that completes once the captured records are confirmed
     */
    public CompletableFuture<Void> flushAsync() {
        long pointer = resource.enter();
        try {
            var future = new NativeFuture<Void>(null, null, false, null);
            future.start(pointer, 4, null, null, null, null, null, null);
            return future;
        } finally {
            resource.exit();
        }
    }

    /**
     * Refuse new records, wait until all that were sent are confirmed or failed, and release the
     * producer. There is no time limit: with the brokers away, this waits for them. Closing again
     * does nothing.
     *
     * <p>An interrupt gives up: unconfirmed records are then abandoned, their outcome is unknown,
     * and the producer stays closed for sends.
     *
     * @throws BusyException if a send is still waiting in another thread; the producer stays open
     * @throws OzzyException if a record failed for good
     */
    @Override
    public void close() {
        NativeFuture.await(closeAsync());
    }

    /**
     * {@link #close()} without blocking. Canceling it, also by {@code orTimeout}, abandons the
     * records that are not confirmed yet and leaves the producer closed for sends. To bound the
     * wait without that, bound a {@link #flushAsync()} first.
     *
     * @return a future that completes once the sent records are confirmed or failed
     */
    public CompletableFuture<Void> closeAsync() {
        return resource.closeAsync(null);
    }
}
