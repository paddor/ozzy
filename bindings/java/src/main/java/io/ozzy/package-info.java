/**
 * Blocking and asynchronous producers and consumers for Ozzy, a partitioned log that brokers own.
 * Ozzy's Rust SDK does the work in a native library: routing, batching, retries, gap repair, and
 * transport. This package adds Java types, futures, and lifetimes.
 *
 * {@snippet :
 * var config = new ClientConfig(List.of(new BrokerAddress(brokerId, peer, dataPeer)));
 * try (var client = Client.connect(config);
 *         var producer = client.producer("orders");
 *         var consumer = client.consumer("orders")) {
 *     PendingRecord pending = producer.send("order-42".getBytes(), SendOptions.key(customer));
 *     Receipt receipt = pending.confirmed(); // durable on the brokers
 *     Record record = consumer.next();
 * }
 * }
 *
 * <h2>One operation per handle</h2>
 *
 * A {@link io.ozzy.Producer}, {@link io.ozzy.Consumer}, or {@link io.ozzy.GroupConsumer} runs one
 * operation at a time. A call that overlaps another one, usually from another thread, does not
 * queue: it throws {@link io.ozzy.BusyException}. Waiting for a confirmation or a flush does not
 * occupy the producer, and a {@link io.ozzy.Client} may open several handles at once.
 *
 * <h2>Blocking calls</h2>
 *
 * They park the calling thread, platform or virtual. Opening a handle fails if no broker answers
 * within the {@linkplain io.ozzy.ClientConfig#requestTimeout() request timeout}; the other calls
 * wait as long as it takes, also while brokers are away. For a time limit, use the {@code Async}
 * twin with {@code orTimeout}.
 *
 * <p>An interrupt ends a wait like canceling its future does: the call throws an {@link
 * io.ozzy.OzzyException} whose cause is an {@link java.lang.InterruptedException}, and the thread
 * stays interrupted. If the result is there already, the call returns it instead.
 *
 * <h2>Futures</h2>
 *
 * <ul>
 *   <li>An {@code Async} method may itself throw a failure that is known at once, such as a closed
 *       or busy handle or an invalid argument. Later ones complete its future exceptionally.
 *   <li>Canceling the returned future, or its {@code orTimeout}, ends the operation and frees the
 *       handle before the future completes. {@code get(timeout, unit)} only stops waiting: the
 *       operation goes on and the handle stays busy. Futures derived with {@code thenApply} and the
 *       like pass neither a cancellation nor a timeout on.
 *   <li>A canceled send was not admitted, and a canceled receive leaves its record for the next
 *       one. If the result came first, {@code cancel} returns false and the future delivers it.
 *   <li>Continuations run on daemon threads named {@code ozzy-callback-N}, as many as the common
 *       pool has, or on the calling thread if the result is there already. Long blocking work in
 *       them delays other completions.
 * </ul>
 *
 * <h2>Closing</h2>
 *
 * Close producers and consumers before their client. Closing twice does nothing. A handle that is
 * dropped without it is released by a cleaner at some later time, and a producer's unconfirmed
 * records are then given up.
 */
package io.ozzy;
