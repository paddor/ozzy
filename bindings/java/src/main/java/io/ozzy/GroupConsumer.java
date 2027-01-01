package io.ozzy;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * One member of a consumer group. Brokers divide the topic's partitions among the members, move
 * them when members come and go, and store the group's progress.
 *
 * <p>Call {@link #acknowledge} for every record once it is processed, in any order. A partition's
 * progress only moves past a record when that one and all before it are acknowledged, so a skipped
 * record holds it back. When a partition moves to another member, or this one restarts, everything
 * from the group's progress on is delivered again, including records acknowledged behind a skipped
 * one. Processing therefore has to cope with repeats.
 *
 * <p>At most 4096 records per partition may be delivered and not yet confirmed as processed. Beyond
 * that, the partition delivers nothing until acknowledgments come in. Other partitions go on.
 *
 * <p>Membership is kept up in the background: a member that processes one record for a long time
 * keeps its partitions.
 */
public final class GroupConsumer implements AutoCloseable, Iterable<Record> {
    final NativeResource resource;

    GroupConsumer(long pointer) {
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
     * Wait for a record of an assigned partition, as long as it takes, also while this member has
     * none. Records of one partition come in order. An interrupted receive loses nothing.
     *
     * <p>Changes of the assignment take effect in the receive calls.
     *
     * @return the next record
     * @throws BusyException if another call waits on this consumer
     * @throws ClosedException if the consumer is closed
     * @throws OzzyException if the wait was interrupted, or the consumer failed, for example
     *     because the group was deleted. After a failure, close it and join again
     */
    public Record next() {
        return Reads.next(resource);
    }

    /**
     * {@link #next()} without blocking. The consumer is busy until the future completes or is
     * canceled, also by {@code orTimeout}, and until then no record can be acknowledged. Canceling
     * loses no record.
     *
     * @return a future that completes with the next record
     */
    public CompletableFuture<Record> nextAsync() {
        return Reads.nextAsync(resource);
    }

    /**
     * Take a record that has arrived, without waiting for one. Empty does not mean that there are
     * no more: joining, subscribing, and the records themselves take a while.
     *
     * @return a ready record, or empty when none is ready
     */
    public Optional<Record> tryNext() {
        return Reads.tryNext(resource);
    }

    /**
     * Report one record as processed. This returns at once; the brokers store the progress shortly
     * after, in the background, and a crash before that has the record delivered again. {@link
     * #close()} waits for it.
     *
     * <p>Like a receive, this needs the consumer for itself, so call it between receives.
     *
     * @param record a record this consumer delivered, not acknowledged before
     * @throws IllegalArgumentException if the record is not pending here, or no longer because its
     *     partition moved
     * @throws OzzyException if its partition moved to another member, which gets the record again
     * @throws BusyException if a receive is waiting; the record is not acknowledged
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
     * Partitions this member read from at its last receive call. None before the first one, after
     * close, and as long as the group has assigned it none.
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

    /**
     * Stop receiving, wait up to about 5 seconds for the brokers to store the acknowledged
     * progress, and leave the group, so that other members take the partitions over at once.
     * Records not acknowledged are delivered to them again. Closing again does nothing.
     *
     * @throws BusyException if a receive is waiting in another thread: interrupt it, or cancel its
     *     future, first
     */
    @Override
    public void close() {
        NativeFuture.await(closeAsync());
    }

    /**
     * {@link #close()} without blocking. Cancel an outstanding receive first.
     *
     * @return a future that completes once this member left the group
     */
    public CompletableFuture<Void> closeAsync() {
        return resource.closeAsync(null);
    }
}
