package io.ozzy;

/**
 * How one consumer got its records, counted since it was opened. Live and replayed records add up
 * to all that were delivered. Counters use unsigned long bits.
 *
 * @param liveRecords records the brokers published as they were stored
 * @param replayedRecords records read from the brokers' logs: history, what the consumer missed
 *     live, and records of partitions that get few
 * @param liveGaps times live delivery had a gap that replay then repaired. No record is lost, and
 *     this is not their number
 */
public record ConsumerStats(long liveRecords, long replayedRecords, long liveGaps) {}
