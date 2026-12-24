package com.ferricstore;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Receives messages that other programs publish on a channel, at the moment they are published.
 *
 * <p><strong>Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.</strong> It also
 * needs the native protocol ({@code ferric://}). Every session opens a connection of its own.
 *
 * <p>A message goes only to those who listen at that moment. Nobody keeps it, so a program that was
 * away has missed it. Use it for "look again" signals, such as clearing a cache. When every message
 * counts, use a {@link StreamStore stream}; when it is work to do, use a Flow.
 *
 * <p>One thread should read from a session.
 *
 * <p>Clear a price from the local cache as soon as another server changes it:
 *
 * <pre>{@code
 * Map<String, Integer> cache = new HashMap<>();
 * try (FerricStorePubSub session = client.pubsubSession()) {
 *     session.subscribe("prices:changed");
 *     while (running()) {
 *         PubSubMessage changed = session.getMessage(Duration.ofSeconds(1));
 *         if (changed != null) {
 *             cache.remove(String.valueOf(changed.message()));
 *         }
 *     }
 * }
 * }</pre>
 *
 * @see FerricStoreClient#pubsubSession()
 * @see FerricStoreClient#publish(String, Object)
 */
public final class FerricStorePubSub implements AutoCloseable {
    private final SessionCommandExecutor executor;
    private final Codec codec;
    private final ArrayDeque<PubSubMessage> pending = new ArrayDeque<>();
    private boolean closed;
    // close() sends SUNSUBSCRIBE only after an SSUBSCRIBE, so sessions on
    // servers without sharded Pub/Sub still close cleanly.
    private boolean shardSubscribed;

    FerricStorePubSub(SessionExecutorFactory factory, Codec codec) {
        this.executor = Objects.requireNonNull(factory.openSession(), "session executor");
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /**
     * Starts listening to one or more channels.
     *
     * <pre>{@code
     * try (FerricStorePubSub session = client.pubsubSession()) {
     *     session.subscribe("orders:paid", "orders:cancelled");
     *     PubSubMessage first = session.getMessage(Duration.ofSeconds(1));
     * }
     * }</pre>
     *
     * @param channels the exact channel names, at least one; use {@link #psubscribe(String...)} for
     *     patterns
     * @return the server's confirmation: for each channel a list of {@code subscribe}, the channel,
     *     and the number of subscriptions
     * @throws IllegalArgumentException if no channel is given or a name is blank
     * @throws IllegalStateException if the session is closed
     */
    public Object subscribe(String... channels) {
        return subscription("SUBSCRIBE", true, channels);
    }

    /**
     * Stops listening to channels.
     *
     * <pre>{@code
     * try (FerricStorePubSub session = client.pubsubSession()) {
     *     session.subscribe("orders:paid", "orders:cancelled");
     *     session.unsubscribe("orders:cancelled");
     * }
     * }</pre>
     *
     * @param channels the channels to leave; none given means all channels of {@link
     *     #subscribe(String...)}
     * @return the server's confirmation
     * @throws IllegalStateException if the session is closed
     */
    public Object unsubscribe(String... channels) {
        return subscription("UNSUBSCRIBE", false, channels);
    }

    /**
     * Starts listening to every channel whose name fits a pattern, also channels that do not exist
     * yet.
     *
     * <p>Follow all orders of one shop:
     *
     * <pre>{@code
     * try (FerricStorePubSub session = client.pubsubSession()) {
     *     session.psubscribe("shop-7:orders:*");
     *     PubSubMessage news = session.getMessage(Duration.ofSeconds(1));
     *     if (news != null) {
     *         System.out.println(news.channel() + ": " + news.message());
     *     }
     * }
     * }</pre>
     *
     * @param patterns the patterns, at least one; {@code *} stands for any text and {@code ?} for
     *     one character
     * @return the server's confirmation
     * @throws IllegalArgumentException if no pattern is given or one is blank
     * @throws IllegalStateException if the session is closed
     */
    public Object psubscribe(String... patterns) {
        return subscription("PSUBSCRIBE", true, patterns);
    }

    /**
     * Stops listening to patterns.
     *
     * <pre>{@code
     * try (FerricStorePubSub session = client.pubsubSession()) {
     *     session.psubscribe("shop-7:orders:*", "shop-7:returns:*");
     *     session.punsubscribe("shop-7:returns:*");
     * }
     * }</pre>
     *
     * @param patterns the patterns to leave, written exactly as when you subscribed; none given
     *     means all patterns
     * @return the server's confirmation
     * @throws IllegalStateException if the session is closed
     */
    public Object punsubscribe(String... patterns) {
        return subscription("PUNSUBSCRIBE", false, patterns);
    }

    /**
     * Starts listening to shard channels: a second, separate set of channels that {@link
     * FerricStoreClient#spublish(String, Object)} writes to.
     *
     * <p>A message published with {@code publish} never arrives here, also when the name is the
     * same. The messages have the kind {@code smessage}.
     *
     * <pre>{@code
     * try (FerricStorePubSub session = client.pubsubSession()) {
     *     session.ssubscribe("cache:prices");
     *     PubSubMessage changed = session.getMessage(Duration.ofSeconds(1));
     * }
     * }</pre>
     *
     * @param channels the shard channels, at least one
     * @return the server's confirmation
     * @throws IllegalArgumentException if no channel is given or a name is blank
     * @throws IllegalStateException if the session is closed
     */
    public Object ssubscribe(String... channels) {
        if (channels.length > 0) {
            shardSubscribed = true;
        }
        return subscription("SSUBSCRIBE", true, channels);
    }

    /**
     * Stops listening to shard channels.
     *
     * <pre>{@code
     * try (FerricStorePubSub session = client.pubsubSession()) {
     *     session.ssubscribe("cache:prices", "cache:stock");
     *     session.sunsubscribe("cache:stock");
     * }
     * }</pre>
     *
     * @param channels the shard channels to leave; none given means all of them
     * @return the server's confirmation
     * @throws IllegalStateException if the session is closed
     */
    public Object sunsubscribe(String... channels) {
        return subscription("SUNSUBSCRIBE", false, channels);
    }

    /**
     * Waits for the next message.
     *
     * <p>Look for a signal between two pieces of work, without waiting:
     *
     * <pre>{@code
     * try (FerricStorePubSub session = client.pubsubSession()) {
     *     session.subscribe("reports:stop");
     *     if (session.getMessage(Duration.ZERO) != null) {
     *         return;
     *     }
     *     sendDailyReport();
     * }
     * }</pre>
     *
     * @param timeout how long to wait; zero only looks at what has already arrived
     * @return the message, or {@code null} when none came in time
     * @throws IllegalArgumentException if the time is negative
     * @throws IllegalStateException if the session is closed
     * @throws FerricStoreException if the connection breaks; the session is then closed, so open a
     *     new one and subscribe again
     */
    public PubSubMessage getMessage(Duration timeout) {
        requireOpen();
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }
        PubSubMessage buffered = pending.pollFirst();
        if (buffered != null) {
            return buffered;
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        Duration remaining = timeout;
        while (!remaining.isNegative()) {
            Object event;
            try {
                event = executor.pollEvent(remaining);
            } catch (RuntimeException error) {
                closeAfterFailure(error);
                throw error;
            }
            if (event == null) {
                return null;
            }
            try {
                decodeEvent(event);
            } catch (RuntimeException error) {
                closeAfterFailure(error);
                throw error;
            }
            PubSubMessage message = pending.pollFirst();
            if (message != null) {
                return message;
            }
            long nanos = deadline - System.nanoTime();
            if (nanos <= 0) {
                return null;
            }
            remaining = Duration.ofNanos(nanos);
        }
        return null;
    }

    /** Ends all subscriptions and closes the connection. Closing twice does nothing. */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        RuntimeException failure = null;
        try {
            executor.execute(List.of("UNSUBSCRIBE"));
        } catch (RuntimeException error) {
            failure = error;
        }
        try {
            executor.execute(List.of("PUNSUBSCRIBE"));
        } catch (RuntimeException error) {
            if (failure == null) {
                failure = error;
            } else {
                failure.addSuppressed(error);
            }
        }
        if (shardSubscribed) {
            try {
                executor.execute(List.of("SUNSUBSCRIBE"));
            } catch (RuntimeException error) {
                if (failure == null) {
                    failure = error;
                } else {
                    failure.addSuppressed(error);
                }
            }
        }
        try {
            executor.close();
        } catch (RuntimeException error) {
            if (failure == null) {
                failure = error;
            } else {
                failure.addSuppressed(error);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private Object subscription(String command, boolean requireValues, String... values) {
        requireOpen();
        if (requireValues && values.length == 0) {
            throw new IllegalArgumentException(command + " requires at least one value");
        }
        List<Object> args = new ArrayList<>(values.length + 1);
        args.add(command);
        for (String value : values) {
            FlowValidation.requireText(value, command + " value");
            args.add(value);
        }
        try {
            return executor.execute(args);
        } catch (RuntimeException error) {
            closeAfterFailure(error);
            throw error;
        }
    }

    private void closeAfterFailure(RuntimeException failure) {
        if (closed) {
            return;
        }
        closed = true;
        try {
            executor.close();
        } catch (RuntimeException closeError) {
            failure.addSuppressed(closeError);
        }
    }

    private void decodeEvent(Object value) {
        Map<String, Object> event = Resp.map(value);
        if (!"PUBSUB_MESSAGE".equals(Resp.string(event.get("event")))) {
            return;
        }
        Map<String, Object> payload = Resp.map(event.get("payload"));
        String kind = Resp.string(payload.get("kind"));
        String channel = Resp.string(payload.get("channel"));
        String pattern = Resp.optionalString(payload.get("pattern"));
        if ("message_batch".equals(kind)) {
            for (Object message : Resp.list(payload.get("messages"))) {
                pending.addLast(
                        new PubSubMessage(
                                "message", channel, decodeMessage(message), pattern, event));
            }
            return;
        }
        if ("message".equals(kind) || "pmessage".equals(kind) || "smessage".equals(kind)) {
            pending.addLast(
                    new PubSubMessage(
                            kind, channel, decodeMessage(payload.get("message")), pattern, event));
        }
    }

    private Object decodeMessage(Object value) {
        return value instanceof byte[] bytes ? codec.decode(bytes) : value;
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("Pub/Sub session is closed");
        }
    }
}
