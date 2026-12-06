package io.ozzy;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** One topic reader. Delivery and checkpoints do not acknowledge application processing. */
public final class Consumer implements AutoCloseable, Iterable<Record> {
    final NativeResource resource;
    private volatile ConsumerStats finalStats;
    private volatile Checkpoint finalCheckpoint;

    Consumer(long pointer) {
        resource = new NativeResource(pointer);
    }

    /** Blocking iteration until closed. Break explicitly when application work is complete. */
    @Override
    public java.util.Iterator<Record> iterator() {
        return Reads.iterator(resource);
    }

    /**
     * Wait for one record, preserving order within each partition. Interruption cancels a pending
     * receive and preserves interrupt status. A delivered native result wins cancellation races.
     *
     * @return the next record
     */
    public Record next() {
        return Reads.next(resource);
    }

    /**
     * Await one record. Canceling pending work returns its native lease before cancel completes. If
     * native delivery already completed, cancellation returns false and its result remains
     * available.
     *
     * @return a future that completes with the next record
     */
    public CompletableFuture<Record> nextAsync() {
        return Reads.nextAsync(resource);
    }

    /**
     * Return a ready record or empty without waiting. Overlapping mutable operations raise
     * BusyException.
     *
     * @return a ready record, or empty when none is ready
     */
    public Optional<Record> tryNext() {
        return Reads.tryNext(resource);
    }

    /**
     * Snapshot first undelivered offsets. Persist only after processing succeeds. Available after
     * close.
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
     * Return cumulative delivery and gap-repair counters, including final counters after close.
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

    /** Release subscriptions and retain final checkpoint/statistics; idempotent. */
    @Override
    public void close() {
        NativeFuture.await(closeAsync());
    }

    /**
     * Release asynchronously. Cancel an outstanding receive before closing.
     *
     * @return a future that completes once subscriptions are released
     */
    public CompletableFuture<Void> closeAsync() {
        return resource.closeAsync(this);
    }
}
