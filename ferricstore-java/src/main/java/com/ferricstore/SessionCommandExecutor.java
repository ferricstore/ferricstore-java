package com.ferricstore;

import java.time.Duration;

/**
 * A connection that belongs to one user of it alone, for commands that must stay on the same
 * connection.
 *
 * <p>A transaction and a Pub/Sub session need this, because the server remembers their state per
 * connection. You meet it only when you write your own {@link SessionExecutorFactory}; otherwise
 * use {@link FerricStoreClient#transaction()} and {@link FerricStoreClient#pubsubSession()}.
 *
 * <p>Send two commands on one connection that nobody else uses:
 *
 * <pre>{@code
 * try (NativeExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
 *         SessionCommandExecutor session = connection.openSession()) {
 *     session.execute(List.of("MULTI"));
 *     session.execute(List.of("DISCARD"));
 * }
 * }</pre>
 */
public interface SessionCommandExecutor extends CommandExecutor, AutoCloseable {
    /**
     * Waits for something the server sends on its own, such as a Pub/Sub message. {@link
     * FerricStorePubSub#getMessage(Duration)} is the friendlier way to do this.
     *
     * <pre>{@code
     * try (NativeExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
     *         SessionCommandExecutor session = connection.openSession()) {
     *     session.execute(List.of("SUBSCRIBE", "news"));
     *     Object event = session.pollEvent(Duration.ofSeconds(5));
     * }
     * }</pre>
     *
     * @param timeout how long to wait; zero looks once and does not wait
     * @return the event as a map, or {@code null} when none came in time
     * @throws UnsupportedOperationException if this kind of session never receives events
     */
    default Object pollEvent(Duration timeout) {
        throw new UnsupportedOperationException("this session does not expose pushed events");
    }

    /**
     * Closes the connection of this session. A transaction that was not executed is thrown away by
     * the server, and subscriptions end.
     */
    @Override
    void close();
}
