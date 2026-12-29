package io.ozzy;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * One member of a consumer group. Brokers assign the topic's partitions among members and store the
 * group's progress. Acknowledge each record after processing it; a partition's progress advances
 * over acknowledged records in order. Unacknowledged records are delivered again to the partition's
 * next owner.
 */
public final class GroupConsumer implements AutoCloseable, Iterable<Record> {
    final NativeResource resource;

    GroupConsumer(long pointer) {
        resource = new NativeResource(pointer);
    }

    /** Blocking iteration until closed. Break explicitly when application work is complete. */
    @Override
    public java.util.Iterator<Record> iterator() {
        return Reads.iterator(resource);
    }

    /**
     * Wait for one record of an assigned partition, preserving order within each partition.
     * Interruption cancels a pending receive and preserves interrupt status.
     *
     * @return the next record
     */
    public Record next() {
        return Reads.next(resource);
    }

    /**
     * Await one record of an assigned partition. Canceling keeps delivery state; no record is lost.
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
     * Submit one processed record. Brokers confirm a partition's progress cumulatively in the
     * background, and close waits for submitted acknowledgments within a bound. Each delivered
     * record is acknowledged at most once.
     *
     * @param record a record this consumer delivered
     * @throws IllegalArgumentException if the record is not pending here, or no longer because
     *     its partition moved
     * @throws OzzyException if the brokers refuse it because its partition moved
     */
    public void acknowledge(Record record) {
        resource.enter();
        try {
            Fast.acknowledge(resource, record.partition(), record.offset());
        } finally {
            resource.exit();
        }
    }

    /**
     * Partitions currently assigned to this member. Assignment changes as members join and leave.
     *
     * @return assigned partition numbers in ascending order
     */
    public List<Integer> partitions() {
        if (resource.isClosed()) return List.of();
        long pointer = resource.enter();
        try {
            var partitions = new ArrayList<Integer>();
            for (long partition : Native.inspect(pointer, 3)) partitions.add((int) partition);
            return List.copyOf(partitions);
        } finally {
            resource.exit();
        }
    }

    /** Wait for submitted acknowledgments within a bound, then leave the group; idempotent. */
    @Override
    public void close() {
        NativeFuture.await(closeAsync());
    }

    /**
     * Close asynchronously. Cancel an outstanding receive before closing.
     *
     * @return a future that completes once this member left the group
     */
    public CompletableFuture<Void> closeAsync() {
        return resource.closeAsync(null);
    }
}
