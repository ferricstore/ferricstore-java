package com.ferricstore;

import java.util.List;

/**
 * Reads and writes sets: groups of different values without an order, such as tags or people
 * online.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>Adding a value twice changes nothing, and testing whether a value is in the set is fast at any
 * size. Use {@link SortedSetStore} when the values have a rank, and {@link HyperLogLogStore} when
 * you only need the approximate number of millions of values.
 *
 * <p>Values go through the client's {@link Codec}. Methods that combine sets need all keys in one
 * hash slot: give them the same <code>{...}</code> part.
 *
 * <p>Find customers who bought both products:
 *
 * <pre>{@code
 * SetStore sets = client.sets();
 * sets.sadd("{buyers}:apple", "ada", "bo");
 * sets.sadd("{buyers}:pear", "bo", "cy");
 * List<Object> both = sets.sinter("{buyers}:apple", "{buyers}:pear"); // [bo]
 * }</pre>
 */
public final class SetStore {
    private final FerricStoreClient client;

    SetStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Adds values to a set.
     *
     * <p>Count a customer once per day:
     *
     * <pre>{@code
     * boolean firstVisit = client.sets().sadd("visitors:2026-03-01", "customer-7") == 1;
     * }</pre>
     *
     * @param key the set; created when it does not exist
     * @param members the values, encoded by the client's codec
     * @return how many were not in the set before
     * @throws FerricStoreException if the key holds another kind of data
     */
    public long sadd(String key, Object... members) {
        List<Object> args = CommandArgs.args("SADD", key);
        for (Object member : members) {
            args.add(client.codec().encode(member));
        }
        return Resp.number(client.command(args));
    }

    /**
     * Removes values from a set. The key disappears with its last value.
     *
     * <pre>{@code
     * client.sets().srem("online", "ada");
     * }</pre>
     *
     * @param key the set
     * @param members the values, encoded by the client's codec
     * @return how many of them were in the set
     */
    public long srem(String key, Object... members) {
        List<Object> args = CommandArgs.args("SREM", key);
        for (Object member : members) {
            args.add(client.codec().encode(member));
        }
        return Resp.number(client.command(args));
    }

    /**
     * Reads all values of a set in one answer.
     *
     * <p>For a set with many thousands of values, use {@link #sscan}.
     *
     * <pre>{@code
     * List<Object> tags = client.sets().smembers("tags:article-9");
     * }</pre>
     *
     * @param key the set
     * @return the decoded values in no particular order; empty when the set does not exist
     */
    public List<Object> smembers(String key) {
        return Resp.list(client.command("SMEMBERS", key)).stream()
                .map(item -> item instanceof byte[] bytes ? client.codec().decode(bytes) : item)
                .toList();
    }

    /**
     * Tells whether a value is in a set.
     *
     * <pre>{@code
     * if (client.sets().sismember("blocked-senders", "spam@example.com")) {
     *     return;
     * }
     * }</pre>
     *
     * @param key the set
     * @param member the value, encoded by the client's codec
     * @return {@code true} when it is in the set
     */
    public boolean sismember(String key, Object member) {
        return Resp.number(client.command("SISMEMBER", key, client.codec().encode(member))) == 1;
    }

    /**
     * Tells for several values whether they are in a set, in one round trip.
     *
     * <pre>{@code
     * List<Boolean> seen = client.sets().smismember("processed-orders", "order-1001", "order-1002");
     * }</pre>
     *
     * @param key the set
     * @param members the values, encoded by the client's codec
     * @return one answer per value, in the same order
     */
    public List<Boolean> smismember(String key, Object... members) {
        List<Object> args = CommandArgs.args("SMISMEMBER", key);
        for (Object member : members) {
            args.add(client.codec().encode(member));
        }
        return Resp.list(client.command(args)).stream()
                .map(value -> Resp.number(value) == 1)
                .toList();
    }

    /**
     * Counts the values in a set.
     *
     * <pre>{@code
     * long online = client.sets().scard("online");
     * }</pre>
     *
     * @param key the set
     * @return the number of values, or 0 when the set does not exist
     */
    public long scard(String key) {
        return Resp.number(client.command("SCARD", key));
    }

    /**
     * Returns the values that are in all of the sets.
     *
     * <pre>{@code
     * List<Object> buyersOfBoth = client.sets().sinter("{buyers}:apple", "{buyers}:pear");
     * }</pre>
     *
     * @param keys the sets, in one hash slot
     * @return the decoded values; empty when one of the sets does not exist
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public List<Object> sinter(String... keys) {
        return members("SINTER", keys);
    }

    /**
     * Returns the values that are in at least one of the sets, each once.
     *
     * <pre>{@code
     * List<Object> allBuyers = client.sets().sunion("{buyers}:apple", "{buyers}:pear");
     * }</pre>
     *
     * @param keys the sets, in one hash slot
     * @return the decoded values
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public List<Object> sunion(String... keys) {
        return members("SUNION", keys);
    }

    /**
     * Returns the values of the first set that are in none of the others.
     *
     * <p>Who bought apples but never pears:
     *
     * <pre>{@code
     * List<Object> offerPears = client.sets().sdiff("{buyers}:apple", "{buyers}:pear");
     * }</pre>
     *
     * @param keys the set to start from, then the sets to subtract, all in one hash slot
     * @return the decoded values
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public List<Object> sdiff(String... keys) {
        return members("SDIFF", keys);
    }

    /**
     * Stores the values of the first set that are in none of the others as a new set.
     *
     * <pre>{@code
     * long count = client.sets()
     *         .sdiffstore("{buyers}:offer", "{buyers}:apple", "{buyers}:pear");
     * }</pre>
     *
     * @param destination where to store the result; replaced when it exists
     * @param keys the set to start from, then the sets to subtract, all in the hash slot of {@code
     *     destination}
     * @return the size of the new set
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public long sdiffstore(String destination, String... keys) {
        return store("SDIFFSTORE", destination, keys);
    }

    /**
     * Stores the values that are in all of the sets as a new set.
     *
     * <pre>{@code
     * long count = client.sets()
     *         .sinterstore("{buyers}:both", "{buyers}:apple", "{buyers}:pear");
     * }</pre>
     *
     * @param destination where to store the result; replaced when it exists
     * @param keys the sets, in the hash slot of {@code destination}
     * @return the size of the new set
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public long sinterstore(String destination, String... keys) {
        return store("SINTERSTORE", destination, keys);
    }

    /**
     * Stores the values that are in at least one of the sets as a new set.
     *
     * <p>Build the set of visitors of the weekend:
     *
     * <pre>{@code
     * long visitors = client.sets()
     *         .sunionstore("{visits}:weekend", "{visits}:saturday", "{visits}:sunday");
     * }</pre>
     *
     * @param destination where to store the result; replaced when it exists
     * @param keys the sets, in the hash slot of {@code destination}
     * @return the size of the new set
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public long sunionstore(String destination, String... keys) {
        return store("SUNIONSTORE", destination, keys);
    }

    /**
     * Counts the values that are in all of the sets, without sending them.
     *
     * <pre>{@code
     * long common = client.sets().sintercard(List.of("{friends}:ada", "{friends}:bo"), 100);
     * }</pre>
     *
     * @param keys the sets, in one hash slot
     * @param limit stop counting at this number, which is faster when you only need "at least 100";
     *     {@code null} counts all
     * @return the number of values, at most {@code limit}
     * @throws IllegalArgumentException if {@code keys} is empty or the keys are in different hash
     *     slots
     */
    public long sintercard(List<String> keys, Integer limit) {
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("SINTERCARD requires at least one key");
        }
        HashSlot.requireSame("SINTERCARD", keys);
        List<Object> args = CommandArgs.args("SINTERCARD", keys.size());
        args.addAll(keys);
        CommandArgs.append(args, "LIMIT", limit);
        return Resp.number(client.command(args));
    }

    /**
     * Picks values at random and leaves them in the set.
     *
     * <pre>{@code
     * Object tip = client.sets().srandmember("daily-tips", null);
     * }</pre>
     *
     * @param key the set
     * @param count {@code null} for one value; a positive number for up to that many different
     *     values; a negative one for exactly that many, where a value may appear twice
     * @return one decoded value or {@code null} when {@code count} is {@code null}; otherwise a
     *     {@code List<Object>}, empty when the set does not exist
     */
    public Object srandmember(String key, Integer count) {
        Object response =
                count == null
                        ? client.command("SRANDMEMBER", key)
                        : client.command("SRANDMEMBER", key, count);
        return count == null
                ? decode(response)
                : Resp.list(response).stream().map(this::decode).toList();
    }

    /**
     * Takes values out of a set at random.
     *
     * <p>Draw three winners who cannot win twice:
     *
     * <pre>{@code
     * List<?> winners = (List<?>) client.sets().spop("raffle:spring", 3);
     * }</pre>
     *
     * @param key the set
     * @param count {@code null} for one value, otherwise the most values to take
     * @return one decoded value or {@code null} when {@code count} is {@code null}; otherwise a
     *     {@code List<Object>}, empty when the set does not exist
     */
    public Object spop(String key, Integer count) {
        Object response =
                count == null ? client.command("SPOP", key) : client.command("SPOP", key, count);
        return count == null
                ? decode(response)
                : Resp.list(response).stream().map(this::decode).toList();
    }

    /**
     * Moves a value from one set to another in one step.
     *
     * <pre>{@code
     * client.sets().smove("{tasks}:open", "{tasks}:done", "write-report");
     * }</pre>
     *
     * @param source the set to take from
     * @param destination the set to add to, in the same hash slot
     * @param member the value, encoded by the client's codec
     * @return {@code true} when moved, {@code false} when it was not in {@code source}
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public boolean smove(String source, String destination, Object member) {
        HashSlot.requireSame("SMOVE", List.of(source, destination));
        return Resp.number(
                        client.command("SMOVE", source, destination, client.codec().encode(member)))
                == 1;
    }

    /**
     * Goes through a large set in small steps.
     *
     * <p>Call it with 0 first and then with the cursor from each answer, until that cursor is 0
     * again.
     *
     * <pre>{@code
     * long cursor = 0;
     * do {
     *     List<?> page = (List<?>) client.sets().sscan("newsletter", cursor, "COUNT", 500);
     *     for (Object member : (List<?>) page.get(1)) {
     *         sendEmail((String) client.codec().decode((byte[]) member));
     *     }
     *     cursor = Long.parseLong(new String((byte[]) page.get(0), StandardCharsets.UTF_8));
     * } while (cursor != 0);
     * }</pre>
     *
     * @param key the set
     * @param cursor 0 to start, then the cursor from the last answer
     * @param options {@code "MATCH", pattern} to filter, {@code "COUNT", number} for the size of a
     *     step
     * @return a list of two: the next cursor as {@code byte[]}, and a list of
     *     <strong>undecoded</strong> values
     */
    public Object sscan(String key, long cursor, Object... options) {
        List<Object> args = CommandArgs.args("SSCAN", key, cursor);
        args.addAll(List.of(options));
        return client.command(args);
    }

    private List<Object> members(String command, String... keys) {
        HashSlot.requireSame(command, List.of(keys));
        List<Object> args = CommandArgs.args(command);
        args.addAll(List.of(keys));
        return Resp.list(client.command(args)).stream().map(this::decode).toList();
    }

    private long store(String command, String destination, String... keys) {
        List<String> all = new java.util.ArrayList<>();
        all.add(destination);
        all.addAll(List.of(keys));
        HashSlot.requireSame(command, all);
        List<Object> args = CommandArgs.args(command, destination);
        args.addAll(List.of(keys));
        return Resp.number(client.command(args));
    }

    private Object decode(Object value) {
        return value instanceof byte[] bytes ? client.codec().decode(bytes) : value;
    }
}
