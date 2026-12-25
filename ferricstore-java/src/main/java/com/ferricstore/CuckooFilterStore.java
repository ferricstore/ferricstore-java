package com.ferricstore;

import java.util.List;

/**
 * Remembers which values it has seen, like {@link BloomFilterStore}, but values can be removed
 * again.
 *
 * <p><strong>Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.</strong>
 *
 * <p>"No" is always right; "yes" is wrong once in a while. Unlike a Bloom filter it can become
 * full, and then {@link #add} fails.
 *
 * <p>Check quickly whether a coupon code may still be valid:
 *
 * <pre>{@code
 * CuckooFilterStore coupons = client.cuckoo();
 * coupons.reserve("coupons:open", 100_000);
 * coupons.addnx("coupons:open", "SPRING-7F3A");
 * boolean maybeValid = coupons.exists("coupons:open", "SPRING-7F3A");
 * coupons.del("coupons:open", "SPRING-7F3A"); // used
 * }</pre>
 */
public final class CuckooFilterStore {
    private final FerricStoreClient client;

    CuckooFilterStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Creates an empty filter of the right size.
     *
     * <pre>{@code
     * client.cuckoo().reserve("coupons:open", 100_000);
     * }</pre>
     *
     * @param key the filter; must not exist yet
     * @param capacity how many values it must hold
     * @param options further arguments, sent as they are; none are documented for FerricStore 0.12
     * @return {@code true} once created
     * @throws FerricStoreException if the key already exists ({@code item exists})
     */
    public boolean reserve(String key, long capacity, Object... options) {
        List<Object> args = CommandArgs.args("CF.RESERVE", key, capacity);
        args.addAll(List.of(options));
        return CommandArgs.ok(client.command(args));
    }

    /**
     * Adds a value, also when it is already there.
     *
     * <p>A value that was added twice has to be removed twice. Use {@link #addnx} to add it once. A
     * missing filter is created for 1024 values.
     *
     * <pre>{@code
     * client.cuckoo().add("coupons:open", "SPRING-7F3A");
     * }</pre>
     *
     * @param key the filter
     * @param element the value, encoded by the client's codec
     * @return {@code true} once added
     * @throws FerricStoreException if the filter is full
     */
    public boolean add(String key, Object element) {
        return Resp.number(client.command("CF.ADD", key, client.codec().encode(element))) == 1;
    }

    /**
     * Adds a value only when it is not there yet.
     *
     * <pre>{@code
     * boolean added = client.cuckoo().addnx("coupons:open", "SPRING-7F3A");
     * }</pre>
     *
     * @param key the filter
     * @param element the value, encoded by the client's codec
     * @return {@code true} when added, {@code false} when it was probably there already
     * @throws FerricStoreException if the filter is full
     */
    public boolean addnx(String key, Object element) {
        return Resp.number(client.command("CF.ADDNX", key, client.codec().encode(element))) == 1;
    }

    /**
     * Removes a value once.
     *
     * <p>Only remove what you added: removing another value can take away one that looks the same
     * to the filter.
     *
     * <pre>{@code
     * client.cuckoo().del("coupons:open", "SPRING-7F3A");
     * }</pre>
     *
     * @param key the filter
     * @param element the value, encoded by the client's codec
     * @return {@code true} when removed, {@code false} when it was not there
     */
    public boolean del(String key, Object element) {
        return Resp.number(client.command("CF.DEL", key, client.codec().encode(element))) == 1;
    }

    /**
     * Tells whether a value is probably in the filter.
     *
     * <pre>{@code
     * boolean maybeOpen = client.cuckoo().exists("coupons:open", "SPRING-7F3A");
     * }</pre>
     *
     * @param key the filter
     * @param element the value, encoded by the client's codec
     * @return {@code false} when it is certainly not there, {@code true} when it probably is
     */
    public boolean exists(String key, Object element) {
        return Resp.number(client.command("CF.EXISTS", key, client.codec().encode(element))) == 1;
    }

    /**
     * Tells for several values whether they are probably in the filter.
     *
     * <pre>{@code
     * List<Boolean> open = client.cuckoo().mexists("coupons:open", "SPRING-7F3A", "SPRING-7F3B");
     * }</pre>
     *
     * @param key the filter
     * @param elements the values, encoded by the client's codec
     * @return one answer per value, in the same order
     */
    public List<Boolean> mexists(String key, Object... elements) {
        List<Object> args = CommandArgs.args("CF.MEXISTS", key);
        for (Object element : elements) {
            args.add(client.codec().encode(element));
        }
        return Resp.list(client.command(args)).stream()
                .map(value -> Resp.number(value) == 1)
                .toList();
    }

    /**
     * Returns about how often a value is in the filter.
     *
     * <pre>{@code
     * long times = client.cuckoo().count("coupons:open", "SPRING-7F3A");
     * }</pre>
     *
     * @param key the filter
     * @param element the value, encoded by the client's codec
     * @return how many times it was added and not removed; may be too high, never too low
     */
    public long count(String key, Object element) {
        return Resp.number(client.command("CF.COUNT", key, client.codec().encode(element)));
    }

    /**
     * Describes a filter: its size and how many values were added and removed.
     *
     * <pre>{@code
     * List<?> namesAndValues = (List<?>) client.cuckoo().info("coupons:open");
     * }</pre>
     *
     * @param key the filter
     * @return a flat list with names as {@code byte[]} and values in turn, such as {@code Size} and
     *     {@code Number of items inserted}
     */
    public Object info(String key) {
        return client.command("CF.INFO", key);
    }
}
