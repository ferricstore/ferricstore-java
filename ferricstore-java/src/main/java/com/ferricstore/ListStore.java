package com.ferricstore;

import java.util.List;

/**
 * Reads and writes lists: ordered values you add and take at both ends, such as recent items or a
 * small queue.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>An item that was popped is gone, even when your program fails right after. For work that must
 * not get lost, with retries and a history, use a Flow: {@link
 * FerricStoreClient#create(CreateOptions)}.
 *
 * <p>Values go through the client's {@link Codec}. The blocking methods ({@link #blpop}, {@link
 * #brpop}, {@link #blmove}, {@link #blmpop}) are the exception: they return what the server sent as
 * {@code byte[]}, so decode it with {@code client.codec()}.
 *
 * <p>Keep the ten pages a customer looked at last:
 *
 * <pre>{@code
 * ListStore lists = client.lists();
 * lists.lpush("recent:ada", "/products/42");
 * lists.ltrim("recent:ada", 0, 9);
 * List<Object> recent = lists.lrange("recent:ada", 0, -1); // newest first
 * }</pre>
 */
public final class ListStore {
    private final FerricStoreClient client;

    ListStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Adds values at the start of a list.
     *
     * <pre>{@code
     * client.lists().lpush("recent:ada", "/products/42");
     * }</pre>
     *
     * @param key the list; created when it does not exist
     * @param elements the values; they are added one after the other, so the last one ends up first
     * @return the new length
     * @throws FerricStoreException if the key holds another kind of data
     */
    public long lpush(String key, Object... elements) {
        return push("LPUSH", key, elements);
    }

    /**
     * Adds values at the end of a list.
     *
     * <pre>{@code
     * client.lists().rpush("print-queue", "invoice-1001.pdf", "invoice-1002.pdf");
     * }</pre>
     *
     * @param key the list; created when it does not exist
     * @param elements the values, added in the order given
     * @return the new length
     * @throws FerricStoreException if the key holds another kind of data
     */
    public long rpush(String key, Object... elements) {
        return push("RPUSH", key, elements);
    }

    /**
     * Takes the first value off a list.
     *
     * <pre>{@code
     * Object file = client.lists().lpop("print-queue"); // the oldest one added with rpush
     * }</pre>
     *
     * @param key the list
     * @return the decoded value, or {@code null} when the list is empty or does not exist
     */
    public Object lpop(String key) {
        return decode(client.command("LPOP", key));
    }

    /**
     * Takes several values off the start of a list.
     *
     * <pre>{@code
     * List<Object> files = client.lists().lpop("print-queue", 10);
     * }</pre>
     *
     * @param key the list
     * @param count the most values to take
     * @return the decoded values, first one first; empty when there are none
     */
    public List<Object> lpop(String key, long count) {
        return Resp.list(client.command("LPOP", key, count)).stream().map(this::decode).toList();
    }

    /**
     * Takes the last value off a list.
     *
     * <p>Undo the last change:
     *
     * <pre>{@code
     * Object lastChange = client.lists().rpop("undo:document-7");
     * }</pre>
     *
     * @param key the list
     * @return the decoded value, or {@code null} when the list is empty or does not exist
     */
    public Object rpop(String key) {
        return decode(client.command("RPOP", key));
    }

    /**
     * Takes several values off the end of a list.
     *
     * <pre>{@code
     * List<Object> lastChanges = client.lists().rpop("undo:document-7", 5);
     * }</pre>
     *
     * @param key the list
     * @param count the most values to take
     * @return the decoded values, last one first; empty when there are none
     */
    public List<Object> rpop(String key, long count) {
        return Resp.list(client.command("RPOP", key, count)).stream().map(this::decode).toList();
    }

    /**
     * Reads a part of a list without changing it.
     *
     * <pre>{@code
     * List<Object> newestFive = client.lists().lrange("recent:ada", 0, 4);
     * }</pre>
     *
     * @param key the list
     * @param start the first position, counted from 0; negative counts from the end, -1 being the
     *     last
     * @param stop the last position, included
     * @return the decoded values; empty when the list does not exist or the range is outside it
     */
    public List<Object> lrange(String key, long start, long stop) {
        return Resp.list(client.command("LRANGE", key, start, stop)).stream()
                .map(this::decode)
                .toList();
    }

    /**
     * Returns the length of a list.
     *
     * <pre>{@code
     * long waiting = client.lists().llen("print-queue");
     * }</pre>
     *
     * @param key the list
     * @return the number of values, or 0 when the list does not exist
     */
    public long llen(String key) {
        return Resp.number(client.command("LLEN", key));
    }

    /**
     * Reads one value by its position.
     *
     * <pre>{@code
     * Object next = client.lists().lindex("print-queue", 0);
     * }</pre>
     *
     * @param key the list
     * @param index the position, counted from 0; negative counts from the end
     * @return the decoded value, or {@code null} when there is nothing at that position
     */
    public Object lindex(String key, long index) {
        return decode(client.command("LINDEX", key, index));
    }

    /**
     * Replaces the value at a position.
     *
     * <pre>{@code
     * client.lists().lset("playlist:ada", 2, "song-77");
     * }</pre>
     *
     * @param key the list
     * @param index the position, counted from 0; negative counts from the end
     * @param value the new value, encoded by the client's codec
     * @return {@code true} once replaced
     * @throws FerricStoreException if the list does not exist or has no such position
     */
    public boolean lset(String key, long index, Object value) {
        return CommandArgs.ok(client.command("LSET", key, index, client.codec().encode(value)));
    }

    /**
     * Removes values that are equal to the given one.
     *
     * <p>Take a cancelled file out of the queue:
     *
     * <pre>{@code
     * client.lists().lrem("print-queue", 0, "invoice-1001.pdf");
     * }</pre>
     *
     * @param key the list
     * @param count how many to remove: a positive number searches from the start, a negative one
     *     from the end, 0 removes all
     * @param value the value to look for; it must encode to the same bytes as the stored one
     * @return how many were removed
     */
    public long lrem(String key, long count, Object value) {
        return Resp.number(client.command("LREM", key, count, client.codec().encode(value)));
    }

    /**
     * Keeps only a part of a list and removes the rest.
     *
     * <p>Keep the hundred newest log lines:
     *
     * <pre>{@code
     * client.lists().ltrim("log:import", -100, -1);
     * }</pre>
     *
     * @param key the list
     * @param start the first position to keep, counted from 0; negative counts from the end
     * @param stop the last position to keep, included
     * @return {@code true}, also when nothing had to be removed
     */
    public boolean ltrim(String key, long start, long stop) {
        return CommandArgs.ok(client.command("LTRIM", key, start, stop));
    }

    /**
     * Finds the position of a value.
     *
     * <p>Tell customers how many are ahead of them:
     *
     * <pre>{@code
     * Object ahead = client.lists().lpos("waiting-room", "customer-7");
     * }</pre>
     *
     * @param key the list
     * @param value the value to look for, encoded by the client's codec
     * @param options {@code "RANK", n} to start at the n-th match, {@code "COUNT", n} for up to n
     *     positions (0 for all), {@code "MAXLEN", n} to look at n values only
     * @return the position counted from 0, or {@code null} when it is not there; with {@code
     *     COUNT}, a list of positions
     */
    public Object lpos(String key, Object value, Object... options) {
        List<Object> args = CommandArgs.args("LPOS", key, client.codec().encode(value));
        args.addAll(List.of(options));
        return client.command(args);
    }

    /**
     * Puts a value before or after another one.
     *
     * <pre>{@code
     * client.lists().linsert("playlist:ada", "AFTER", "song-12", "song-13");
     * }</pre>
     *
     * @param key the list
     * @param where {@code BEFORE} or {@code AFTER}
     * @param pivot the value to look for; the first match counts
     * @param value the value to insert, encoded by the client's codec
     * @return the new length, or -1 when {@code pivot} is not in the list
     * @throws IllegalArgumentException if {@code where} is something else
     */
    public long linsert(String key, String where, Object pivot, Object value) {
        String normalized = where.toUpperCase(java.util.Locale.ROOT);
        if (!"BEFORE".equals(normalized) && !"AFTER".equals(normalized)) {
            throw new IllegalArgumentException("where must be BEFORE or AFTER");
        }
        return Resp.number(
                client.command(
                        "LINSERT",
                        key,
                        normalized,
                        client.codec().encode(pivot),
                        client.codec().encode(value)));
    }

    /**
     * Takes a value from one list and puts it on another in one step, so it is never in neither.
     *
     * <p>Remember what is being printed, so it can be put back after a crash:
     *
     * <pre>{@code
     * Object file = client.lists().lmove("{print}:waiting", "{print}:active", "LEFT", "RIGHT");
     * }</pre>
     *
     * @param source the list to take from
     * @param destination the list to add to, in the same hash slot
     * @param from {@code LEFT} takes the first value, {@code RIGHT} the last
     * @param to {@code LEFT} adds it at the start, {@code RIGHT} at the end
     * @return the decoded value, or {@code null} when {@code source} is empty
     * @throws FerricStoreException if the lists are in different hash slots ({@code CROSSSLOT});
     *     give both the same <code>{...}</code> part
     */
    public Object lmove(String source, String destination, String from, String to) {
        return decode(client.command("LMOVE", source, destination, from, to));
    }

    /**
     * Takes the first value off a list, and waits for one when all are empty.
     *
     * <p>The answer holds up one of the client's connections or requests while it waits, so use a
     * client of its own for a program that waits all the time.
     *
     * <pre>{@code
     * List<?> found = (List<?>) client.lists().blpop(List.of("print-queue"), 5);
     * if (found != null) {
     *     print((String) client.codec().decode((byte[]) found.get(1)));
     * }
     * }</pre>
     *
     * @param keys the lists to look at, in this order
     * @param timeoutSeconds how long to wait; 0 waits without end
     * @return a list of two {@code byte[]}: the key and the <strong>undecoded</strong> value;
     *     {@code null} when the time ran out
     */
    public Object blpop(List<String> keys, long timeoutSeconds) {
        List<Object> args = CommandArgs.args("BLPOP");
        args.addAll(keys);
        args.add(timeoutSeconds);
        return client.command(args);
    }

    /**
     * Takes the last value off a list, and waits for one when all are empty.
     *
     * <pre>{@code
     * List<?> found = (List<?>) client.lists().brpop(List.of("undo:document-7"), 1);
     * Object change = found == null ? null : client.codec().decode((byte[]) found.get(1));
     * }</pre>
     *
     * @param keys the lists to look at, in this order
     * @param timeoutSeconds how long to wait; 0 waits without end
     * @return a list of two {@code byte[]}: the key and the <strong>undecoded</strong> value;
     *     {@code null} when the time ran out
     */
    public Object brpop(List<String> keys, long timeoutSeconds) {
        List<Object> args = CommandArgs.args("BRPOP");
        args.addAll(keys);
        args.add(timeoutSeconds);
        return client.command(args);
    }

    /**
     * Moves a value from one list to another, and waits for one when the first list is empty.
     *
     * <pre>{@code
     * byte[] file = (byte[]) client.lists()
     *         .blmove("{print}:waiting", "{print}:active", "LEFT", "RIGHT", 5);
     * }</pre>
     *
     * @param source the list to take from
     * @param destination the list to add to, in the same hash slot
     * @param from {@code LEFT} takes the first value, {@code RIGHT} the last
     * @param to {@code LEFT} adds it at the start, {@code RIGHT} at the end
     * @param timeoutSeconds how long to wait, fractions allowed; 0 waits without end
     * @return the <strong>undecoded</strong> value as {@code byte[]}, or {@code null} when the time
     *     ran out
     * @throws FerricStoreException if the lists are in different hash slots
     */
    public Object blmove(
            String source, String destination, String from, String to, double timeoutSeconds) {
        return client.command("BLMOVE", source, destination, from, to, timeoutSeconds);
    }

    /**
     * Takes several values off the first list that has any, and waits when all are empty.
     *
     * <p>Serve urgent print jobs before normal ones:
     *
     * <pre>{@code
     * List<?> found = (List<?>) client.lists()
     *         .blmpop(5, List.of("{print}:urgent", "{print}:normal"), "LEFT", 10);
     * }</pre>
     *
     * @param timeoutSeconds how long to wait, fractions allowed; 0 waits without end
     * @param keys the lists to look at, in this order; only one of them is read
     * @param direction {@code LEFT} takes from the start, {@code RIGHT} from the end
     * @param count the most values to take; {@code null} for one
     * @return a list of two: the key as {@code byte[]} and a list of <strong>undecoded</strong>
     *     values; {@code null} when the time ran out
     * @throws IllegalArgumentException if {@code keys} is empty
     */
    public Object blmpop(
            double timeoutSeconds, List<String> keys, String direction, Integer count) {
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("BLMPOP requires at least one key");
        }
        List<Object> args = CommandArgs.args("BLMPOP", timeoutSeconds, keys.size());
        args.addAll(keys);
        args.add(direction);
        CommandArgs.append(args, "COUNT", count);
        return client.command(args);
    }

    /**
     * Adds values at the start of a list, but only when the list already exists.
     *
     * <p>Update "recently viewed" only for customers who turned it on:
     *
     * <pre>{@code
     * client.lists().lpushx("recent:ada", "/products/42");
     * }</pre>
     *
     * @param key the list
     * @param elements the values, encoded by the client's codec
     * @return the new length, or 0 when the list does not exist and nothing was added
     */
    public long lpushx(String key, Object... elements) {
        return push("LPUSHX", key, elements);
    }

    /**
     * Adds values at the end of a list, but only when the list already exists.
     *
     * <pre>{@code
     * client.lists().rpushx("live-chat:42", "Ada joined");
     * }</pre>
     *
     * @param key the list
     * @param elements the values, encoded by the client's codec
     * @return the new length, or 0 when the list does not exist and nothing was added
     */
    public long rpushx(String key, Object... elements) {
        return push("RPUSHX", key, elements);
    }

    /**
     * Moves the last value of one list to the start of another.
     *
     * <p>The same as {@link #lmove} with {@code RIGHT} and {@code LEFT}; use that one in new code.
     *
     * <pre>{@code
     * Object file = client.lists().rpoplpush("{print}:waiting", "{print}:active");
     * }</pre>
     *
     * @param source the list to take from
     * @param destination the list to add to, in the same hash slot
     * @return the decoded value, or {@code null} when {@code source} is empty
     * @throws FerricStoreException if the lists are in different hash slots
     */
    public Object rpoplpush(String source, String destination) {
        return decode(client.command("RPOPLPUSH", source, destination));
    }

    private long push(String command, String key, Object... elements) {
        List<Object> args = CommandArgs.args(command, key);
        for (Object element : elements) {
            args.add(client.codec().encode(element));
        }
        return Resp.number(client.command(args));
    }

    private Object decode(Object value) {
        return value instanceof byte[] bytes ? client.codec().decode(bytes) : value;
    }
}
