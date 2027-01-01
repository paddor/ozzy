package io.ozzy;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Where a {@link Consumer} starts, and which partitions it reads.
 *
 * <p>Without a partition selection it reads the whole topic, and also partitions the topic gets
 * later, from their first record on. A checkpoint may then lack only partitions added since it was
 * taken. With a selection, the checkpoint has to cover exactly the selected partitions.
 *
 * @param start where to start without a checkpoint
 * @param checkpoint position to resume from, or null; requires {@link Start#EARLIEST}
 * @param partitions numbers of the partitions to read, or null for all
 */
public record ReaderOptions(Start start, Checkpoint checkpoint, List<Integer> partitions) {
    /** Initial position when no checkpoint is supplied. */
    public enum Start {
        /** The first record each partition still has, then everything after it. */
        EARLIEST,
        /**
         * Only records confirmed after the consumer has subscribed. It subscribes to each partition
         * with its first receive call, not when it is opened, so records sent between the two are
         * skipped.
         */
        LATEST
    }

    /** Read all partitions from the earliest retained record. */
    public ReaderOptions() {
        this(Start.EARLIEST, null, null);
    }

    /**
     * Resume from a checkpoint, reading the partitions it has and no others. To also read
     * partitions that the topic got later, use the full constructor with null partitions.
     *
     * @param checkpoint position to resume from
     */
    public ReaderOptions(Checkpoint checkpoint) {
        this(
                Start.EARLIEST,
                Objects.requireNonNull(checkpoint),
                List.copyOf(checkpoint.positions().keySet()));
    }

    /**
     * Copy the selection. Whether the partitions exist and the checkpoint fits is checked when the
     * consumer opens.
     *
     * @throws IllegalArgumentException if a checkpoint comes with {@link Start#LATEST}, or the
     *     selection is empty or has negative or repeated numbers
     */
    public ReaderOptions {
        Objects.requireNonNull(start);
        if (checkpoint != null && start != Start.EARLIEST)
            throw new IllegalArgumentException("start and checkpoint are exclusive");
        if (partitions != null) {
            partitions = List.copyOf(partitions);
            if (partitions.isEmpty()
                    || partitions.stream().anyMatch(p -> p < 0)
                    || partitions.stream().distinct().count() != partitions.size())
                throw new IllegalArgumentException("invalid partition selection");
        }
    }

    long[] settings() {
        var values = new ArrayList<Long>();
        values.add(checkpoint != null ? 2L : start == Start.EARLIEST ? 0L : 1L);
        values.add(partitions == null ? -1L : (long) partitions.size());
        if (partitions != null) for (int p : partitions) values.add((long) p);
        if (checkpoint != null) {
            values.add(checkpoint.topicId().getMostSignificantBits());
            values.add(checkpoint.topicId().getLeastSignificantBits());
            checkpoint
                    .positions()
                    .forEach(
                            (p, o) -> {
                                values.add((long) p);
                                values.add(o);
                            });
        }
        return values.stream().mapToLong(Long::longValue).toArray();
    }
}
