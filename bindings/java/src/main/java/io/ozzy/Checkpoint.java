package io.ozzy;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * How far a {@link Consumer} has delivered, for an application that keeps its own progress. Ozzy
 * does not store it. Save it once every record delivered before it is processed, and resume with
 * {@link ReaderOptions#ReaderOptions(Checkpoint)}. Records processed after the last saved
 * checkpoint are delivered again after a crash.
 *
 * <p>A checkpoint belongs to one topic incarnation: a topic deleted and created again under the
 * same name refuses it. It does not hold records back from retention. If the next record of a
 * partition has expired meanwhile, reading fails rather than skipping ahead.
 *
 * @param topicId exact topic incarnation
 * @param positions numeric partition to first undelivered offset (unsigned long bits), for every
 *     partition the consumer reads
 */
public record Checkpoint(UUID topicId, Map<Integer, Long> positions) {
    /**
     * Copy the positions.
     *
     * @throws IllegalArgumentException if a partition is negative
     */
    public Checkpoint {
        Objects.requireNonNull(topicId);
        positions = Map.copyOf(positions);
        if (positions.keySet().stream().anyMatch(p -> p < 0))
            throw new IllegalArgumentException("negative partition");
    }
}
