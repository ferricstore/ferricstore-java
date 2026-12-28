package com.ferricstore;

import java.util.List;

/**
 * Keeps the most frequent values of a long stream, such as the most searched words, in a fixed
 * amount of memory.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>The counts are estimates. Use {@link SortedSetStore} when there are few enough values to count
 * each one exactly.
 *
 * <p>The ten most searched words of the day:
 *
 * <pre>{@code
 * TopKStore searches = client.topk();
 * searches.reserve("searches:today", 10);
 * searches.add("searches:today", "shoes", "hat", "shoes");
 * List<Object> wordsAndCounts = searches.list("searches:today", true);
 * }</pre>
 */
public final class TopKStore {
    private final FerricStoreClient client;

    TopKStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Creates an empty list for the k most frequent values.
     *
     * <pre>{@code
     * client.topk().reserve("searches:today", 10);
     * }</pre>
     *
     * @param key the list; must not exist yet
     * @param k how many values to keep
     * @return {@code true} once created
     * @throws IllegalArgumentException if {@code key} is empty or {@code k} is not positive
     * @throws FerricStoreException if the key already exists
     */
    public boolean reserve(String key, long k) {
        return reserve(key, k, TopKReserveOptions.builder().build());
    }

    /**
     * Creates an empty list for the k most frequent values, with a size of the counter table you
     * choose.
     *
     * <p>More exact counts for a busy shop:
     *
     * <pre>{@code
     * client.topk().reserve("searches:today", 10,
     *         TopKReserveOptions.builder().width(2_000).depth(7).build());
     * }</pre>
     *
     * @param key the list; must not exist yet
     * @param k how many values to keep
     * @param options the size of the counter table; see {@link TopKReserveOptions}
     * @return {@code true} once created
     * @throws IllegalArgumentException if {@code key} is empty or {@code k} is not positive
     * @throws FerricStoreException if the key already exists
     */
    public boolean reserve(String key, long k, TopKReserveOptions options) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("TOPK.RESERVE key must not be empty");
        }
        if (k <= 0) {
            throw new IllegalArgumentException("TOPK.RESERVE k must be positive");
        }
        List<Object> command = CommandArgs.args("TOPK.RESERVE", key, k);
        if (options.width() != null) {
            command.add(options.width());
            command.add(options.depth());
        }
        return CommandArgs.ok(client.command(command));
    }

    /**
     * Counts values once each.
     *
     * <pre>{@code
     * client.topk().add("searches:today", "shoes", "hat");
     * }</pre>
     *
     * @param key the list; it must exist, see {@link #reserve(String, long)}
     * @param elements the values, encoded by the client's codec
     * @return one entry per value, in the same order: the value that had to leave the list for it
     *     as undecoded {@code byte[]}, or {@code null}
     * @throws FerricStoreException if the list does not exist
     */
    public List<Object> add(String key, Object... elements) {
        List<Object> args = CommandArgs.args("TOPK.ADD", key);
        for (Object element : elements) {
            args.add(client.codec().encode(element));
        }
        return Resp.list(client.command(args));
    }

    /**
     * Tells whether values are among the most frequent ones now.
     *
     * <pre>{@code
     * boolean trending = client.topk().query("searches:today", "shoes").get(0).equals(1L);
     * }</pre>
     *
     * @param key the list
     * @param elements the values, encoded by the client's codec
     * @return one {@code Long} per value, in the same order: 1 when it is in the list, otherwise 0
     * @throws FerricStoreException if the list does not exist
     */
    public List<Object> query(String key, Object... elements) {
        List<Object> args = CommandArgs.args("TOPK.QUERY", key);
        for (Object element : elements) {
            args.add(client.codec().encode(element));
        }
        return Resp.list(client.command(args));
    }

    /**
     * Counts values a number of times each, for example from a batch you added up yourself.
     *
     * <pre>{@code
     * client.topk().incrBy("searches:today", "shoes", 25, "hat", 4);
     * }</pre>
     *
     * @param key the list; it must exist
     * @param itemIncrementPairs value, count, value, count and so on
     * @return one entry per value: the value that had to leave the list for it as undecoded {@code
     *     byte[]}, or {@code null}
     * @throws FerricStoreException if the list does not exist or a count is missing
     */
    public List<Object> incrBy(String key, Object... itemIncrementPairs) {
        List<Object> args = CommandArgs.args("TOPK.INCRBY", key);
        for (int index = 0; index < itemIncrementPairs.length; index++) {
            Object value = itemIncrementPairs[index];
            args.add(index % 2 == 0 ? client.codec().encode(value) : value);
        }
        return Resp.list(client.command(args));
    }

    /**
     * Returns the most frequent values, the most frequent one first.
     *
     * <pre>{@code
     * for (Object word : client.topk().list("searches:today", false)) {
     *     System.out.println(client.codec().decode((byte[]) word));
     * }
     * }</pre>
     *
     * @param key the list
     * @param withCount {@code true} to get each estimated count after its value
     * @return the <strong>undecoded</strong> values as {@code byte[]}; with counts value, {@code
     *     Long}, value, {@code Long}
     * @throws FerricStoreException if the list does not exist
     */
    public List<Object> list(String key, boolean withCount) {
        return Resp.list(
                withCount
                        ? client.command("TOPK.LIST", key, "WITHCOUNT")
                        : client.command("TOPK.LIST", key));
    }

    /**
     * Returns about how often values were counted.
     *
     * <pre>{@code
     * long searches = (Long) client.topk().count("searches:today", "shoes").get(0);
     * }</pre>
     *
     * @param key the list
     * @param elements the values, encoded by the client's codec
     * @return one estimate per value as a {@code Long}, in the same order
     * @throws FerricStoreException if the list does not exist
     */
    public List<Object> count(String key, Object... elements) {
        List<Object> args = CommandArgs.args("TOPK.COUNT", key);
        for (Object element : elements) {
            args.add(client.codec().encode(element));
        }
        return Resp.list(client.command(args));
    }

    /**
     * Describes a list: how many values it keeps and the size of its counter table.
     *
     * <pre>{@code
     * List<?> namesAndValues = (List<?>) client.topk().info("searches:today");
     * }</pre>
     *
     * @param key the list
     * @return a flat list with the names {@code k}, {@code width} and {@code depth} as {@code
     *     byte[]}, each followed by its number
     */
    public Object info(String key) {
        return client.command("TOPK.INFO", key);
    }
}
