package io.ozzy;

import java.util.Objects;
import java.util.UUID;

/**
 * How a {@link GroupConsumer} joins its group.
 *
 * @param member nonzero ID of this member. A worker may keep it across restarts: joining with it
 *     fences the earlier instance. Never run two members with one ID at a time, as both join again
 *     when they are fenced, and so keep taking the partitions from each other
 * @param start first position of each partition when this join creates the group; an existing
 *     group keeps its stored progress
 */
public record GroupOptions(UUID member, ReaderOptions.Start start) {
    /** A random member ID; a group created by this join starts at the earliest retained record. */
    public GroupOptions() {
        this(UUID.randomUUID(), ReaderOptions.Start.EARLIEST);
    }

    /**
     * Check the member ID.
     *
     * @throws IllegalArgumentException if it is zero
     */
    public GroupOptions {
        Objects.requireNonNull(member);
        Objects.requireNonNull(start);
        if (member.getMostSignificantBits() == 0 && member.getLeastSignificantBits() == 0)
            throw new IllegalArgumentException("member must be a nonzero UUID");
    }

    long[] settings() {
        return new long[] {
            start == ReaderOptions.Start.EARLIEST ? 0 : 1,
            member.getMostSignificantBits(),
            member.getLeastSignificantBits()
        };
    }
}
