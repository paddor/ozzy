package io.ozzy;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Reads the partitions of one topic on its own, independently of every other consumer. Brokers keep
 * no progress for it: to go on after a restart, save a {@link #checkpoint()} and open the next
 * consumer with it. For progress that brokers keep, and for sharing a topic among workers, use a
 * {@link GroupConsumer}.
 *
 * <p>It delivers each partition's records in the order of their offsets, each once and without a
 * gap, also across broken connections and leader changes. Records of different partitions have no
 * order between them.
 *
 * <p>If records that come next have expired under the topic's retention, the consumer does not skip
 * them: the receive throws. After a receive has thrown an {@link OzzyException} for anything but an
 * interrupt, the consumer delivers nothing more. Close it and open another.
 */
public final class Consumer implements AutoCloseable, Iterable<Record> {
    final NativeResource resource;
    private volatile ConsumerStats finalStats;
    private volatile Checkpoint finalCheckpoint;

    Consumer(long pointer) {
        resource = new NativeResource(pointer);
    }

    /**
     * Iterate with {@link #next()}. There is no end of the topic: after the last record the loop
     * waits for new ones. It ends when the loop itself breaks, or has closed the consumer.
     */
    @Override
    public java.util.Iterator<Record> iterator() {
        return Reads.iterator(resource);
    }

    /**
     * Wait for the next record, as long as it takes. An interrupted receive loses nothing: the next
     * one returns the record.
     *
     * @return the next record
     * @throws BusyException if another call waits on this consumer
     * @throws ClosedException if the consumer is closed
     * @throws OzzyException if the wait was interrupted, or the consumer failed
     */
    public Record next() {
        return Reads.next(resource);
    }

    /**
     * {@link #next()} without blocking. The consumer is busy until the future completes or is
     * canceled, also by {@code orTimeout}. Canceling loses no record: if one had arrived already,
     * {@code cancel} returns false and the future has it.
     *
     * @return a future that completes with the next record
     */
    public CompletableFuture<Record> nextAsync() {
        return Reads.nextAsync(resource);
    }

    /**
     * Take a record that has arrived, without waiting for one. Empty does not mean that the topic
     * has no more: the first calls only start the subscriptions, and later ones may come before the
     * records do.
     *
     * @return a ready record, or empty when none is ready
     */
    public Optional<Record> tryNext() {
        return Reads.tryNext(resource);
    }

    /**
     * How far this consumer has delivered. It counts every record handed out, whether or not it has
     * been processed, so save it only when they all are. The last one stays available after close.
     *
     * @return the first undelivered offset of each selected partition
     */
    public Checkpoint checkpoint() {
        if (resource.isClosed()) return finalCheckpoint;
        long pointer = resource.enter();
        try {
            return checkpoint(Native.inspect(pointer, 1));
        } finally {
            resource.exit();
        }
    }

    /**
     * Counters since the consumer was opened. The last ones stay available after close.
     *
     * @return cumulative reader counters
     */
    public ConsumerStats stats() {
        if (resource.isClosed()) return finalStats;
        long pointer = resource.enter();
        try {
            return stats(Native.inspect(pointer, 2));
        } finally {
            resource.exit();
        }
    }

    void captureClosed(long pointer) {
        finalCheckpoint = checkpoint(Native.inspect(pointer, 1));
        finalStats = stats(Native.inspect(pointer, 2));
    }

    private static Checkpoint checkpoint(long[] words) {
        Map<Integer, Long> positions = new LinkedHashMap<>();
        for (int i = 2; i < words.length; i += 2) positions.put((int) words[i], words[i + 1]);
        return new Checkpoint(new UUID(words[0], words[1]), positions);
    }

    private static ConsumerStats stats(long[] words) {
        return new ConsumerStats(words[0], words[1], words[2]);
    }

    /**
     * Stop reading and release the subscriptions. Closing again does nothing.
     *
     * @throws BusyException if a receive is waiting in another thread: interrupt it, or cancel its
     *     future, first
     */
    @Override
    public void close() {
        NativeFuture.await(closeAsync());
    }

    /**
     * {@link #close()} without blocking. Cancel an outstanding receive first. If this is canceled,
     * the consumer takes no more calls; close again to finish.
     *
     * @return a future that completes once subscriptions are released
     */
    public CompletableFuture<Void> closeAsync() {
        return resource.closeAsync(this);
    }
}
