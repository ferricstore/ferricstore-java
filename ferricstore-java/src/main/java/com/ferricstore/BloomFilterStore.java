package com.ferricstore;

import java.util.List;

/**
 * Remembers which values it has seen, in very little memory, with a small chance of a wrong "yes".
 *
 * <p><strong>Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.</strong>
 *
 * <p>"No" is always right; "yes" is wrong with the error rate you choose. That is enough to skip
 * work that was probably done, or to ask a slow database only when the answer may be yes. Values
 * cannot be removed: use {@link CuckooFilterStore} if you need that. Use {@link SetStore} when a
 * wrong "yes" is not acceptable.
 *
 * <p>Do not send the same newsletter twice to one address:
 *
 * <pre>{@code
 * BloomFilterStore sent = client.bloom();
 * sent.reserve("sent:newsletter-12", 0.001, 1_000_000);
 * if (sent.add("sent:newsletter-12", customerEmail)) {
 *     sendEmail(customerEmail);
 * }
 * }</pre>
 */
public final class BloomFilterStore {
    private final FerricStoreClient client;

    BloomFilterStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Creates an empty filter of the right size.
     *
     * <p>The size cannot be changed later. With more values than {@code capacity}, wrong "yes"
     * answers become more frequent.
     *
     * <pre>{@code
     * client.bloom().reserve("seen:article-ids", 0.01, 500_000);
     * }</pre>
     *
     * @param key the filter; must not exist yet
     * @param errorRate how often "yes" may be wrong, such as 0.01 for one in a hundred
     * @param capacity how many different values you expect
     * @param options none on FerricStore 0.12, which refuses further arguments
     * @return {@code true} once created
     * @throws FerricStoreException if the key already exists ({@code item exists})
     */
    public boolean reserve(String key, double errorRate, long capacity, Object... options) {
        List<Object> args = CommandArgs.args("BF.RESERVE", key, errorRate, capacity);
        args.addAll(List.of(options));
        return CommandArgs.ok(client.command(args));
    }

    /**
     * Adds a value and tells whether it is new.
     *
     * <p>A missing filter is created for only 100 values with an error rate of 0.01. Call {@link
     * #reserve} first for more.
     *
     * <pre>{@code
     * boolean isNew = client.bloom().add("seen:article-ids", "article-9");
     * }</pre>
     *
     * @param key the filter
     * @param element the value, encoded by the client's codec
     * @return {@code true} when it was certainly not there before; {@code false} when it probably
     *     was
     */
    public boolean add(String key, Object element) {
        return Resp.number(client.command("BF.ADD", key, client.codec().encode(element))) == 1;
    }

    /**
     * Adds several values in one round trip.
     *
     * <pre>{@code
     * List<Object> added = client.bloom().madd("seen:article-ids", "article-9", "article-10");
     * }</pre>
     *
     * @param key the filter
     * @param elements the values, encoded by the client's codec
     * @return one {@code Long} per value, in the same order: 1 when it is new, 0 when it was
     *     probably there
     */
    public List<Object> madd(String key, Object... elements) {
        List<Object> args = CommandArgs.args("BF.MADD", key);
        for (Object element : elements) {
            args.add(client.codec().encode(element));
        }
        return Resp.list(client.command(args));
    }

    /**
     * Tells whether a value was probably added.
     *
     * <pre>{@code
     * if (!client.bloom().exists("known-emails", customerEmail)) {
     *     createAccount(customerEmail); // certainly new
     * }
     * }</pre>
     *
     * @param key the filter
     * @param element the value, encoded by the client's codec
     * @return {@code false} when it was certainly not added or the filter does not exist; {@code
     *     true} when it probably was
     */
    public boolean exists(String key, Object element) {
        return Resp.number(client.command("BF.EXISTS", key, client.codec().encode(element))) == 1;
    }

    /**
     * Tells for several values whether they were probably added.
     *
     * <pre>{@code
     * List<Boolean> seen = client.bloom().mexists("seen:article-ids", "article-9", "article-10");
     * }</pre>
     *
     * @param key the filter
     * @param elements the values, encoded by the client's codec
     * @return one answer per value, in the same order
     */
    public List<Boolean> mexists(String key, Object... elements) {
        List<Object> args = CommandArgs.args("BF.MEXISTS", key);
        for (Object element : elements) {
            args.add(client.codec().encode(element));
        }
        return Resp.list(client.command(args)).stream()
                .map(value -> Resp.number(value) == 1)
                .toList();
    }

    /**
     * Returns how many different values were added, as far as the filter can tell.
     *
     * <pre>{@code
     * long articles = client.bloom().card("seen:article-ids");
     * }</pre>
     *
     * @param key the filter
     * @return the number of values
     */
    public long card(String key) {
        return Resp.number(client.command("BF.CARD", key));
    }

    /**
     * Describes a filter: its capacity, error rate and how many values it holds.
     *
     * <pre>{@code
     * List<?> namesAndValues = (List<?>) client.bloom().info("seen:article-ids");
     * }</pre>
     *
     * @param key the filter
     * @return a flat list with names as {@code byte[]} and values in turn, such as {@code
     *     Capacity}, {@code Number of items inserted} and {@code Error rate}
     * @throws FerricStoreException if the filter does not exist
     */
    public Object info(String key) {
        return client.command("BF.INFO", key);
    }
}
