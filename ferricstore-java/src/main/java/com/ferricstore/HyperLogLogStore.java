package com.ferricstore;

import java.util.List;

/**
 * Counts different values approximately, in 16 KB however many there are.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>Use it for numbers such as "different visitors this month", where a small error does not
 * matter and storing every visitor would take too much memory. It cannot tell which values it has
 * seen: use {@link SetStore} or {@link BloomFilterStore} for that.
 *
 * <p>Different visitors per day and over the whole weekend:
 *
 * <pre>{@code
 * HyperLogLogStore visitors = client.hyperloglog();
 * visitors.pfadd("{visitors}:saturday", "ada", "bo", "ada");
 * visitors.pfadd("{visitors}:sunday", "bo", "cy");
 * long weekend = visitors.pfcount("{visitors}:saturday", "{visitors}:sunday"); // about 3
 * }</pre>
 */
public final class HyperLogLogStore {
    private final FerricStoreClient client;

    HyperLogLogStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Adds values to a counter.
     *
     * <pre>{@code
     * client.hyperloglog().pfadd("visitors:2026-03", "customer-7");
     * }</pre>
     *
     * @param key the counter; created when it does not exist
     * @param elements the values, encoded by the client's codec
     * @return 1 when the estimate may have changed, 0 when all values were known
     */
    public long pfadd(String key, Object... elements) {
        List<Object> args = CommandArgs.args("PFADD", key);
        for (Object element : elements) {
            args.add(client.codec().encode(element));
        }
        return Resp.number(client.command(args));
    }

    /**
     * Returns about how many different values were added.
     *
     * <pre>{@code
     * long visitors = client.hyperloglog().pfcount("visitors:2026-03");
     * }</pre>
     *
     * @param keys one counter, or several to count values that are in any of them; a value in two
     *     counters counts once
     * @return the estimate, or 0 when nothing was added
     */
    public long pfcount(String... keys) {
        List<Object> args = CommandArgs.args("PFCOUNT");
        args.addAll(List.of(keys));
        return Resp.number(client.command(args));
    }

    /**
     * Stores the combination of several counters as a new one.
     *
     * <p>Turn daily counters into a monthly one:
     *
     * <pre>{@code
     * client.hyperloglog().pfmerge("{visitors}:march", "{visitors}:1", "{visitors}:2");
     * }</pre>
     *
     * @param destination where to store the result; what it already counted is kept
     * @param sourceKeys the counters to combine, in the hash slot of {@code destination}
     * @return {@code true} once stored
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public boolean pfmerge(String destination, String... sourceKeys) {
        List<String> all = new java.util.ArrayList<>();
        all.add(destination);
        all.addAll(List.of(sourceKeys));
        HashSlot.requireSame("PFMERGE", all);
        List<Object> args = CommandArgs.args("PFMERGE", destination);
        args.addAll(List.of(sourceKeys));
        return CommandArgs.ok(client.command(args));
    }
}
