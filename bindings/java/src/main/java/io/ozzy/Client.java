package io.ozzy;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The connections to the brokers, shared by every producer and consumer opened through it. It
 * may be used from several threads at once, and opens of different handles do not wait for each
 * other.
 *
 * <p>Close its producers and consumers first, then the client. What is still open then fails, and
 * the outcome of records that were not confirmed by then is unknown.
 */
public final class Client implements AutoCloseable {
    final NativeResource resource;
    private final ClientConfig config;

    Client(long pointer, ClientConfig config) {
        this.config = config;
        resource = new NativeResource(pointer);
    }

    /**
     * Start the SDK and begin connecting. This does not wait for a broker to answer, so a client is
     * no proof that one is up: opening a producer or consumer is the first call that fails then.
     * Connections are made again in the background whenever they break.
     *
     * @param config brokers, bounds, and reservations
     * @return the client
     * @throws IllegalArgumentException if the bounds do not fit together, or an endpoint or key is
     *     not valid
     * @throws OzzyException if a broker's host name does not resolve, or the SDK cannot start
     */
    public static Client connect(ClientConfig config) {
        return NativeFuture.await(connectAsync(config));
    }

    /**
     * {@link #connect} without blocking. Every failure completes the future exceptionally, an
     * invalid configuration too. Canceling it releases what was opened.
     *
     * @param config brokers, bounds, and reservations
     * @return a future that completes with the client
     */
    public static CompletableFuture<Client> connectAsync(ClientConfig config) {
        Objects.requireNonNull(config);
        var future = new NativeFuture<Client>(null, config, false, null);
        String[] addresses = new String[config.brokers().size() * 3];
        long[] ids = new long[config.brokers().size() * 2];
        for (int i = 0; i < config.brokers().size(); i++) {
            BrokerAddress b = config.brokers().get(i);
            addresses[3 * i] = b.peer();
            addresses[3 * i + 1] = b.dataPeer();
            addresses[3 * i + 2] = b.publicKey();
            ids[2 * i] = b.nodeId().getMostSignificantBits();
            ids[2 * i + 1] = b.nodeId().getLeastSignificantBits();
        }
        String keyFile = config.keyFile() == null ? null : config.keyFile().toString();
        future.open(addresses, ids, config.settings(), keyFile);
        return future;
    }

    /**
     * Open a new producer with a generated identity. The topic has to exist; it is looked up within
     * the request timeout.
     *
     * @param topic topic name
     * @return a producer with a new identity
     * @throws OzzyException if there is no such topic, no broker answers in time, or the
     *     {@linkplain ClientConfig.Capacity capacity} is used up
     */
    public Producer producer(String topic) {
        return producer(topic, null, false);
    }

    /**
     * Resume the producer with a saved identity, so that it continues its retry sequences. It needs
     * the same topic: one deleted and created again under that name refuses the identity. Records
     * whose confirmation the old process did not see are not sent again by this.
     *
     * <p>Without {@code takeover}, the old process must have stopped. With it, the brokers fence
     * that process first: its later sends fail. Both ask the leader of every partition in turn, and
     * wait as long as one has none. A failed takeover may already have fenced some partitions;
     * repeating it is safe.
     *
     * @param topic topic name
     * @param identity saved 32-byte identity from {@link Producer#identity()}, or null for a new
     *     one
     * @param takeover fence the identity's current epoch; requires an identity
     * @return the opened producer
     */
    public Producer producer(String topic, byte[] identity, boolean takeover) {
        return NativeFuture.await(producerAsync(topic, identity, takeover));
    }

    /**
     * {@link #producer(String)} without blocking.
     *
     * @param topic topic name
     * @return a future that completes with a producer with a new identity
     */
    public CompletableFuture<Producer> producerAsync(String topic) {
        return producerAsync(topic, null, false);
    }

    /**
     * {@link #producer(String, byte[], boolean)} without blocking. A failed or canceled takeover
     * may already have fenced some partitions.
     *
     * @param topic topic name
     * @param identity saved 32-byte identity from {@link Producer#identity()}, or null for a new
     *     one
     * @param takeover fence the identity's current epoch; requires an identity
     * @return a future that completes with the opened producer
     */
    public CompletableFuture<Producer> producerAsync(
            String topic, byte[] identity, boolean takeover) {
        Objects.requireNonNull(topic);
        if (identity != null && identity.length != 32)
            throw new IllegalArgumentException("identity must be 32 bytes");
        if (takeover && identity == null)
            throw new IllegalArgumentException("takeover requires identity");
        return open(1, topic, new long[] {takeover ? 1 : 0}, identity);
    }

    /**
     * Read all partitions from the earliest retained record on, then new records as they come.
     *
     * @param topic topic name
     * @return a reader of all partitions from the earliest retained record
     */
    public Consumer consumer(String topic) {
        return consumer(topic, new ReaderOptions());
    }

    /**
     * Open with a chosen start, checkpoint, and partition selection. Opening looks the topic up and
     * checks the options. Each partition is subscribed to by the first receive, which is also when
     * {@link ReaderOptions.Start#LATEST} finds its position.
     *
     * @param topic topic name
     * @param options history start, checkpoint, and partition selection
     * @return the opened consumer
     * @throws OzzyException if there is no such topic or partition, the checkpoint is of another
     *     topic or does not cover the selection, no broker answers within the request timeout, or
     *     the {@linkplain ClientConfig.Capacity capacity} is used up
     */
    public Consumer consumer(String topic, ReaderOptions options) {
        return NativeFuture.await(consumerAsync(topic, options));
    }

    /**
     * {@link #consumer(String)} without blocking.
     *
     * @param topic topic name
     * @return a future that completes with a reader of all partitions from the earliest retained
     *     record
     */
    public CompletableFuture<Consumer> consumerAsync(String topic) {
        return consumerAsync(topic, new ReaderOptions());
    }

    /**
     * {@link #consumer(String, ReaderOptions)} without blocking.
     *
     * @param topic topic name
     * @param options history start, checkpoint, and partition selection
     * @return a future that completes with the opened consumer
     */
    public CompletableFuture<Consumer> consumerAsync(String topic, ReaderOptions options) {
        Objects.requireNonNull(topic);
        Objects.requireNonNull(options);
        return open(2, topic, options.settings(), null);
    }

    /**
     * Join a consumer group as a new member, with a random member ID. A group that does not exist
     * yet is created, and starts at the earliest retained record.
     *
     * @param topic topic name
     * @param group group name
     * @return the joined member
     */
    public GroupConsumer groupConsumer(String topic, String group) {
        return groupConsumer(topic, group, new GroupOptions());
    }

    /**
     * Join a consumer group. This looks the topic up and returns; joining goes on in the
     * background. The member has no partitions until the group assigns it some, which takes effect
     * in its receive calls. With more members than partitions, some members get none.
     *
     * @param topic topic name; the topic may have at most 1024 partitions
     * @param group group name
     * @param options member identity and the start of a newly created group
     * @return the joining member
     * @throws OzzyException if there is no such topic, the group name is not valid, no broker
     *     answers within the request timeout, or the topic does not fit the {@linkplain
     *     ClientConfig.Capacity capacity}
     */
    public GroupConsumer groupConsumer(String topic, String group, GroupOptions options) {
        return NativeFuture.await(groupConsumerAsync(topic, group, options));
    }

    /**
     * {@link #groupConsumer(String, String, GroupOptions)} without blocking.
     *
     * @param topic topic name
     * @param group group name
     * @param options member identity and the start of a newly created group
     * @return a future that completes with the joining member
     */
    public CompletableFuture<GroupConsumer> groupConsumerAsync(
            String topic, String group, GroupOptions options) {
        Objects.requireNonNull(topic);
        Objects.requireNonNull(group);
        Objects.requireNonNull(options);
        long pointer = resource.enter();
        try {
            var future = new NativeFuture<GroupConsumer>(null, config, false, null);
            future.group(pointer, topic, group, options.settings());
            return future;
        } finally {
            resource.exit();
        }
    }

    // An open clones the client's shared links during the native call, so the
    // client's lease ends on return and other opens may run concurrently.
    private <T> CompletableFuture<T> open(int op, String topic, long[] options, byte[] identity) {
        long pointer = resource.enter();
        try {
            var future = new NativeFuture<T>(null, config, false, null);
            future.start(pointer, op, topic, options, null, null, null, identity);
            return future;
        } finally {
            resource.exit();
        }
    }

    /**
     * Close the connections and stop the SDK's threads. Does not wait for confirmations:
     * {@linkplain Producer#close() close the producers} first. Closing again does nothing.
     */
    @Override
    public void close() {
        NativeFuture.await(closeAsync());
    }

    /**
     * {@link #close()} without blocking. Canceling it leaves the client closed for new calls; close
     * again to finish.
     *
     * @return a future that completes once shutdown finishes
     */
    public CompletableFuture<Void> closeAsync() {
        return resource.closeAsync(null);
    }
}
