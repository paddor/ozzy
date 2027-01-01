package io.ozzy;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Brokers and bounds of one client. Every handle the client opens shares them, and they are fixed
 * once it is connected. Start with {@link #ClientConfig(List)} and change what matters through the
 * {@code with} methods: {@link Capacity} for more handles or partitions, {@link Limits} for larger
 * records, {@link Batching} for throughput. An APPEND below is one request with a batch of records
 * for one partition.
 *
 * <p>Single values are checked here. Bounds that do not fit together, an endpoint or key that does
 * not parse, and keys missing on one side fail {@link Client#connect} with an {@link
 * IllegalArgumentException}.
 *
 * @param brokers the sole broker, or all three of a quorum deployment
 * @param limits bounds of one record, one batch, and one received frame
 * @param capacity room for partitions, producers, and consumers
 * @param batching how producers fill and send batches
 * @param requestTimeout how long one request to a broker may take, such as looking up the topic
 *     when a handle opens. It does not limit sending, confirmations, or receiving, which go on once
 *     the brokers are back
 * @param compression how producers pack APPENDs; consumers read every encoding
 * @param ownerThreads Rust SDK threads (1 to 64); partition writers take them in turn, while reads
 *     and control stay on the first
 * @param keyFile this client's secret key file, which {@code ozzy keygen} creates, or null in a
 *     deployment without keys
 */
public record ClientConfig(
        List<BrokerAddress> brokers,
        Limits limits,
        Capacity capacity,
        Batching batching,
        Duration requestTimeout,
        Compression compression,
        int ownerThreads,
        Path keyFile) {
    /**
     * Payload packing of a producer's APPENDs, which the brokers also store. Consumers decode every
     * encoding, whatever their own setting. Over {@code lz4+tcp://} endpoints, which compress on
     * their own, use {@link #RAW}.
     */
    public enum Compression {
        /** The default: LZ4 over the whole APPEND, sent raw when that is smaller. */
        LZ4,
        /** Uncompressed APPEND payloads. */
        RAW,
        /**
         * Whole-APPEND Zstd at the SDK's fixed level, falling back to raw when smaller.
         * Experimental: less tested than LZ4; packs large APPENDs about 12% smaller for more
         * producer and consumer CPU.
         */
        ZSTD
    }

    /**
     * Bounds of records, batches, and frames. Sizes count uncompressed bytes. The brokers have
     * limits of their own: a record above theirs fails its send, whatever is allowed here.
     *
     * @param packetBytes maximum payload of one APPEND sent or frame received; a record has to fit
     * @param recordBytes maximum bytes of one record, all parts together. A larger one is refused
     *     with an {@link IllegalArgumentException}
     * @param records maximum records in one APPEND, of which at most 2048 are used. Small records
     *     fill a batch by count before {@link Batching#targetBytes()} if it is low, which costs
     *     throughput
     * @param parts maximum parts in one APPEND, and so also in one record
     * @param readerRecords maximum records in a received frame. It does not depend on {@code
     *     records}: brokers may put records of several APPENDs into one frame
     * @param readerParts maximum parts in a received frame
     */
    public record Limits(
            int packetBytes,
            int recordBytes,
            int records,
            int parts,
            int readerRecords,
            int readerParts) {
        /** Use 1 MiB packets, 64 KiB records, 1024/2048 outbound and 2048/2048 inbound bounds. */
        public Limits() {
            this(1048576, 65536, 1024, 2048, 2048, 2048);
        }

        /**
         * Check that every bound is positive.
         *
         * @throws IllegalArgumentException if one is not
         */
        public Limits {
            if (packetBytes <= 0
                    || recordBytes <= 0
                    || records <= 0
                    || parts <= 0
                    || readerRecords <= 0
                    || readerParts <= 0)
                throw new IllegalArgumentException("limits must be positive");
        }
    }

    /**
     * Room for this client's handles. The client reserves enough for every producer to write to,
     * and every consumer to read, all of {@code partitions} at once, so handles on smaller topics
     * leave room for more of them. Opening a handle beyond that room fails with an {@link
     * OzzyException}; closing one makes room again.
     *
     * @param partitions partitions of all topics this client uses while it is open, together with
     *     those the topics may get later. A topic that does not fit cannot be opened
     * @param producers producers that are open at a time
     * @param consumers consumers that are open at a time, group consumers included
     * @param readerQueueMessages published frames held per partition until the application takes
     *     them, 1 through 64. A consumer that is further behind loses nothing: it reads on from the
     *     brokers' logs
     */
    public record Capacity(int partitions, int producers, int consumers, int readerQueueMessages) {
        /** Reserve 16 partitions, one producer, one consumer, and a 32-frame queue. */
        public Capacity() {
            this(16, 1, 1, 32);
        }

        /**
         * Check each value by itself.
         *
         * @throws IllegalArgumentException if one is not positive, or the queue is above 64
         */
        public Capacity {
            if (partitions <= 0
                    || producers <= 0
                    || consumers <= 0
                    || readerQueueMessages < 1
                    || readerQueueMessages > 64)
                throw new IllegalArgumentException("invalid client capacity");
        }
    }

    /**
     * Producer batching per partition. A batch is full when it reaches the target or a {@link
     * Limits} bound, such as {@code records}. Full batches may go out while earlier APPENDs await
     * confirmation, up to {@code inflightAppends}. A partial batch waits for those confirmations,
     * and a record with nothing in flight before it goes out at once: no timer delays it. A
     * positive {@code pendingBytes} bounds the admitted, unconfirmed bytes of each producer across
     * all its partitions: {@code send} waits for confirmations beyond it, so a saturated client
     * holds a short queue instead of a long one.
     *
     * <p>For throughput, raise the target, and with it {@link Limits#records()} if records are
     * small. More APPENDs in flight help a partition that gets a batch sooner than it confirms one.
     *
     * @param targetBytes uncompressed APPEND payload target; a larger record goes alone
     * @param inflightAppends APPENDs awaiting confirmation per partition, 1 to 64
     * @param pendingBytes unconfirmed bytes per producer across partitions; 0 bounds each
     *     partition only. A record larger than this still goes, once nothing else is pending
     */
    public record Batching(int targetBytes, int inflightAppends, long pendingBytes) {
        /** Use a 64 KiB target, four APPENDs in flight, and per-partition bounds only. */
        public Batching() {
            this(65536, 4);
        }

        /**
         * Bound each partition only.
         *
         * @param targetBytes uncompressed APPEND payload target; a larger record goes alone
         * @param inflightAppends APPENDs awaiting confirmation per partition, 1 to 64
         */
        public Batching(int targetBytes, int inflightAppends) {
            this(targetBytes, inflightAppends, 0);
        }

        /**
         * Check the signs. {@link Client#connect} refuses more than 64 APPENDs in flight.
         *
         * @throws IllegalArgumentException if the target or the APPENDs in flight are not positive,
         *     or the pending bytes are negative
         */
        public Batching {
            if (targetBytes <= 0 || inflightAppends <= 0 || pendingBytes < 0)
                throw new IllegalArgumentException("batching must be positive");
        }
    }

    /**
     * Construct with the default limits, capacity, and batching, a request timeout of 5 seconds,
     * LZ4, one SDK owner thread, and no key. The defaults have room for one producer and one
     * consumer on up to 16 partitions.
     *
     * @param brokers the sole broker, or all three of a quorum deployment
     */
    public ClientConfig(List<BrokerAddress> brokers) {
        this(
                brokers,
                new Limits(),
                new Capacity(),
                new Batching(),
                Duration.ofSeconds(5),
                Compression.LZ4);
    }

    /**
     * Construct with one SDK owner thread and no key.
     *
     * @param brokers the sole broker, or all three of a quorum deployment
     * @param limits bounds of one record, one batch, and one received frame
     * @param capacity room for partitions, producers, and consumers
     * @param batching how producers fill and send batches
     * @param requestTimeout how long one request to a broker may take
     * @param compression how producers pack APPENDs
     */
    public ClientConfig(
            List<BrokerAddress> brokers,
            Limits limits,
            Capacity capacity,
            Batching batching,
            Duration requestTimeout,
            Compression compression) {
        this(brokers, limits, capacity, batching, requestTimeout, compression, 1, null);
    }

    /**
     * Copy the addresses and check each value by itself.
     *
     * @throws IllegalArgumentException if there are not one or three brokers with different
     *     identities, the timeout is not positive, or the owner threads are not 1 to 64
     * @throws ArithmeticException if the timeout does not fit a long of nanoseconds
     */
    public ClientConfig {
        brokers = List.copyOf(brokers);
        Objects.requireNonNull(limits);
        Objects.requireNonNull(capacity);
        Objects.requireNonNull(batching);
        Objects.requireNonNull(requestTimeout);
        Objects.requireNonNull(compression);
        if (brokers.size() != 1 && brokers.size() != 3)
            throw new IllegalArgumentException("supply one or three brokers");
        if (brokers.stream().map(BrokerAddress::nodeId).distinct().count() != brokers.size())
            throw new IllegalArgumentException("duplicate broker identity");
        if (requestTimeout.isNegative() || requestTimeout.isZero())
            throw new IllegalArgumentException("request timeout must be positive");
        if (ownerThreads < 1 || ownerThreads > 64)
            throw new IllegalArgumentException("owner threads must be 1 to 64");
        requestTimeout.toNanos();
    }

    /**
     * Return a copy selecting payload compression.
     *
     * @param value payload compression
     * @return the updated copy
     */
    public ClientConfig withCompression(Compression value) {
        return new ClientConfig(
                brokers, limits, capacity, batching, requestTimeout, value, ownerThreads, keyFile);
    }

    /**
     * Return a copy with new bounds for records, batches, and received frames.
     *
     * @param value record, batch, and frame bounds
     * @return the updated copy
     */
    public ClientConfig withLimits(Limits value) {
        return new ClientConfig(
                brokers, value, capacity, batching, requestTimeout, compression, ownerThreads, keyFile);
    }

    /**
     * Return a copy with room for other numbers of partitions, producers, and consumers.
     *
     * @param value room for partitions and handles
     * @return the updated copy
     */
    public ClientConfig withCapacity(Capacity value) {
        return new ClientConfig(
                brokers, limits, value, batching, requestTimeout, compression, ownerThreads, keyFile);
    }

    /**
     * Return a copy with new producer batching.
     *
     * @param value how producers fill and send batches
     * @return the updated copy
     */
    public ClientConfig withBatching(Batching value) {
        return new ClientConfig(
                brokers, limits, capacity, value, requestTimeout, compression, ownerThreads, keyFile);
    }

    /**
     * Return a copy with another request timeout.
     *
     * @param value how long one request to a broker may take; positive, at most 24 hours
     * @return the updated copy
     */
    public ClientConfig withRequestTimeout(Duration value) {
        return new ClientConfig(
                brokers, limits, capacity, batching, value, compression, ownerThreads, keyFile);
    }

    /**
     * Return a copy with a number of Rust SDK owner threads. Partition writers take them in turn,
     * so one client's producers spread over several cores.
     *
     * @param value SDK owner threads, 1 to 64
     * @return the updated copy
     */
    public ClientConfig withOwnerThreads(int value) {
        return new ClientConfig(brokers, limits, capacity, batching, requestTimeout, compression, value, keyFile);
    }

    /**
     * Return a copy that proves a key. Every broker then needs its public key.
     *
     * @param value secret key file, or null for a deployment without keys
     * @return the updated copy
     */
    public ClientConfig withKeyFile(Path value) {
        return new ClientConfig(
                brokers,
                limits,
                capacity,
                batching,
                requestTimeout,
                compression,
                ownerThreads,
                value);
    }

    // The native side reads these by position.
    long[] settings() {
        return new long[] {
            limits.packetBytes,
            limits.recordBytes,
            limits.records,
            limits.parts,
            limits.readerRecords,
            limits.readerParts,
            capacity.partitions,
            capacity.producers,
            capacity.consumers,
            capacity.readerQueueMessages,
            batching.targetBytes,
            batching.inflightAppends,
            requestTimeout.toNanos(),
            switch (compression) {
                case RAW -> 0;
                case LZ4 -> 1;
                case ZSTD -> 2;
            },
            ownerThreads,
            batching.pendingBytes
        };
    }
}
