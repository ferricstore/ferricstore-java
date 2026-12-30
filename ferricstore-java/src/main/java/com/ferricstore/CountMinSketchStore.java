package com.ferricstore;

import java.util.List;

/**
 * Counts how often each value appears, for a very large number of different values, in a fixed
 * amount of memory.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>The count of a value may be too high, never too low. Use it for questions such as "how often
 * was this address seen", where exact counters for every value would take too much memory. Use
 * {@link TopKStore} when you want the most frequent values themselves.
 *
 * <p>Requests per IP address:
 *
 * <pre>{@code
 * CountMinSketchStore requests = client.cms();
 * requests.initByProb("requests:today", 0.001, 0.01);
 * requests.incrBy("requests:today", "203.0.113.7", 1);
 * long seen = (Long) requests.query("requests:today", "203.0.113.7").get(0);
 * }</pre>
 */
public final class CountMinSketchStore {
    private final FerricStoreClient client;

    CountMinSketchStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Creates an empty counter table with a size you choose.
     *
     * <p>{@link #initByProb} works out the size from the error you accept, which is easier.
     *
     * <pre>{@code
     * client.cms().initByDim("requests:today", 2_000, 5);
     * }</pre>
     *
     * @param key the table; must not exist yet
     * @param width counters per row; more makes the counts more exact
     * @param depth number of rows; more makes a large error less likely
     * @return {@code true} once created
     * @throws FerricStoreException if the key already exists
     */
    public boolean initByDim(String key, long width, long depth) {
        return CommandArgs.ok(client.command("CMS.INITBYDIM", key, width, depth));
    }

    /**
     * Creates an empty counter table for the error you accept.
     *
     * <p>At most 0.1% of all counted events too high, for 99 values out of 100:
     *
     * <pre>{@code
     * client.cms().initByProb("requests:today", 0.001, 0.01);
     * }</pre>
     *
     * @param key the table; must not exist yet
     * @param error how much too high a count may be, as a share of everything counted
     * @param probability how often the error may be larger than that
     * @return {@code true} once created
     * @throws FerricStoreException if the key already exists
     */
    public boolean initByProb(String key, double error, double probability) {
        return CommandArgs.ok(client.command("CMS.INITBYPROB", key, error, probability));
    }

    /**
     * Counts a value a number of times.
     *
     * <pre>{@code
     * client.cms().incrBy("requests:today", "203.0.113.7", 3L);
     * }</pre>
     *
     * @param key the table; it must exist, see {@link #initByProb}
     * @param item the value, encoded by the client's codec
     * @param count how often it appeared, at least 1
     * @return a list with the new estimate as a {@code Long}
     * @throws FerricStoreException if the table does not exist
     */
    public List<Object> incrBy(String key, Object item, long count) {
        return Resp.list(client.command("CMS.INCRBY", key, client.codec().encode(item), count));
    }

    /**
     * Counts several values in one round trip.
     *
     * <pre>{@code
     * client.cms().incrBy("requests:today", "203.0.113.7", 3, "203.0.113.9", 1);
     * }</pre>
     *
     * @param key the table; it must exist
     * @param itemIncrementPairs value, count, value, count and so on
     * @return one new estimate per value as a {@code Long}, in the same order
     * @throws IllegalArgumentException if the list is empty or a count is missing
     * @throws FerricStoreException if the table does not exist
     */
    public List<Object> incrBy(String key, Object... itemIncrementPairs) {
        if (itemIncrementPairs.length == 0 || itemIncrementPairs.length % 2 != 0) {
            throw new IllegalArgumentException(
                    "CMS.INCRBY requires one or more item/increment pairs");
        }
        List<Object> args = CommandArgs.args("CMS.INCRBY", key);
        for (int index = 0; index < itemIncrementPairs.length; index++) {
            args.add(
                    index % 2 == 0
                            ? client.codec().encode(itemIncrementPairs[index])
                            : itemIncrementPairs[index]);
        }
        return Resp.list(client.command(args));
    }

    /**
     * Returns about how often values were counted.
     *
     * <pre>{@code
     * long seen = (Long) client.cms().query("requests:today", "203.0.113.7").get(0);
     * }</pre>
     *
     * @param key the table
     * @param items the values, encoded by the client's codec
     * @return one estimate per value as a {@code Long}, in the same order; 0 for a value that never
     *     appeared
     * @throws FerricStoreException if the table does not exist
     */
    public List<Object> query(String key, Object... items) {
        List<Object> args = CommandArgs.args("CMS.QUERY", key);
        for (Object item : items) {
            args.add(client.codec().encode(item));
        }
        return Resp.list(client.command(args));
    }

    /**
     * Adds up several tables into one.
     *
     * <p>All tables need the same width and depth, and the same hash slot.
     *
     * <p>Combine the counts of two web servers:
     *
     * <pre>{@code
     * client.cms().merge("{requests}:all", 2, "{requests}:web-1", "{requests}:web-2");
     * }</pre>
     *
     * @param destination where to store the sum; created when it does not exist, replaced when it
     *     does
     * @param sourceAndOptions the number of source tables, their keys, and optionally {@code
     *     "WEIGHTS"} with one number per table to multiply it by
     * @return {@code true} once stored
     * @throws FerricStoreException if the tables have different sizes or a source does not exist
     */
    public boolean merge(String destination, Object... sourceAndOptions) {
        List<Object> args = CommandArgs.args("CMS.MERGE", destination);
        args.addAll(List.of(sourceAndOptions));
        return CommandArgs.ok(client.command(args));
    }

    /**
     * Describes a table: its width, its depth and how many events were counted.
     *
     * <pre>{@code
     * List<?> namesAndValues = (List<?>) client.cms().info("requests:today");
     * }</pre>
     *
     * @param key the table
     * @return a flat list with the names {@code width}, {@code depth} and {@code count} as {@code
     *     byte[]}, each followed by its number
     */
    public Object info(String key) {
        return client.command("CMS.INFO", key);
    }
}
