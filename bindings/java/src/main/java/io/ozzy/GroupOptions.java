package io.ozzy;

import java.util.Objects;
import java.util.UUID;

/**
 * Consumer group membership options.
 *
 * @param member member identity, stable across restarts of one worker. A newer consumer with the
 *     same identity fences the older one.
 * @param start first position of each partition when this join creates the group; an existing
 *     group keeps its stored progress
 */
public record GroupOptions(UUID member, ReaderOptions.Start start) {
    /** A new member identity; a group created by this join starts at the earliest record. */
    public GroupOptions() {
        this(UUID.randomUUID(), ReaderOptions.Start.EARLIEST);
    }

    /** Validate the member identity and start. */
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
