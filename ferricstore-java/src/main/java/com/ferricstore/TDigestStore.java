package com.ferricstore;

import java.util.List;

/**
 * Answers questions such as "how slow are the slowest 1% of requests" without keeping every
 * measurement.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>A digest takes numbers and estimates their distribution in a small, fixed amount of memory. It
 * is most exact at both ends, where the interesting values usually are.
 *
 * <p>Methods that return a list give the numbers as text in {@code byte[]}; turn one into a number
 * with {@code Double.parseDouble(new String(bytes, StandardCharsets.UTF_8))}.
 *
 * <p>The 99th percentile of response times:
 *
 * <pre>{@code
 * TDigestStore latency = client.tdigest();
 * latency.create("latency:checkout");
 * latency.add("latency:checkout", 12.5, 15.0, 18.2, 250.0);
 * byte[] p99 = (byte[]) latency.quantile("latency:checkout", 0.99).get(0);
 * double slowMs = Double.parseDouble(new String(p99, StandardCharsets.UTF_8));
 * }</pre>
 */
public final class TDigestStore {
    private final FerricStoreClient client;

    TDigestStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Creates an empty digest.
     *
     * <pre>{@code
     * client.tdigest().create("latency:checkout", "COMPRESSION", 200);
     * }</pre>
     *
     * @param key the digest; must not exist yet
     * @param options {@code "COMPRESSION", number}: higher is more exact and takes more memory; 100
     *     when left out
     * @return {@code true} once created
     * @throws FerricStoreException if the key already exists
     */
    public boolean create(String key, Object... options) {
        List<Object> args = CommandArgs.args("TDIGEST.CREATE", key);
        args.addAll(List.of(options));
        return CommandArgs.ok(client.command(args));
    }

    /**
     * Adds measurements.
     *
     * <pre>{@code
     * client.tdigest().add("latency:checkout", 12.5, 15.0, 18.2);
     * }</pre>
     *
     * @param key the digest; it must exist, see {@link #create}
     * @param values the numbers, at least one
     * @return {@code true} once added
     * @throws FerricStoreException if the digest does not exist
     */
    public boolean add(String key, double... values) {
        List<Object> args = CommandArgs.args("TDIGEST.ADD", key);
        for (double value : values) {
            args.add(value);
        }
        return CommandArgs.ok(client.command(args));
    }

    /**
     * Estimates the value below which a share of all measurements lies.
     *
     * <p>The median and the 99th percentile:
     *
     * <pre>{@code
     * List<Object> medianAndP99 = client.tdigest().quantile("latency:checkout", 0.5, 0.99);
     * }</pre>
     *
     * @param key the digest
     * @param quantiles the shares, each from 0 to 1
     * @return one number as {@code byte[]} text per share, in the same order; {@code nan} when the
     *     digest is empty
     * @throws FerricStoreException if the digest does not exist
     */
    public List<Object> quantile(String key, double... quantiles) {
        List<Object> args = CommandArgs.args("TDIGEST.QUANTILE", key);
        for (double quantile : quantiles) {
            args.add(quantile);
        }
        return Resp.list(client.command(args));
    }

    /**
     * Removes all measurements but keeps the digest and its settings.
     *
     * <p>Start a new hour:
     *
     * <pre>{@code
     * client.tdigest().reset("latency:checkout");
     * }</pre>
     *
     * @param key the digest
     * @return {@code true} once emptied
     */
    public boolean reset(String key) {
        return CommandArgs.ok(client.command("TDIGEST.RESET", key));
    }

    /**
     * Estimates which share of all measurements is at or below a value.
     *
     * <p>How many requests took at most 200 ms:
     *
     * <pre>{@code
     * List<Object> share = client.tdigest().cdf("latency:checkout", 200.0); // "0.97" as bytes
     * }</pre>
     *
     * @param key the digest
     * @param values the values to look at
     * @return one share from 0 to 1 as {@code byte[]} text per value, in the same order
     */
    public List<Object> cdf(String key, double... values) {
        return doubles("TDIGEST.CDF", key, values);
    }

    /**
     * Estimates how many measurements are below a value.
     *
     * <pre>{@code
     * long faster = (Long) client.tdigest().rank("latency:checkout", 200.0).get(0);
     * }</pre>
     *
     * @param key the digest
     * @param values the values to look at
     * @return one {@code Long} per value; -1 when it is below all measurements, and the number of
     *     measurements when it is above all
     */
    public List<Object> rank(String key, double... values) {
        return doubles("TDIGEST.RANK", key, values);
    }

    /**
     * Estimates how many measurements are above a value.
     *
     * <pre>{@code
     * long slower = (Long) client.tdigest().reverseRank("latency:checkout", 200.0).get(0);
     * }</pre>
     *
     * @param key the digest
     * @param values the values to look at
     * @return one {@code Long} per value; -1 when it is above all measurements, and the number of
     *     measurements when it is below all
     */
    public List<Object> reverseRank(String key, double... values) {
        return doubles("TDIGEST.REVRANK", key, values);
    }

    /**
     * Estimates the measurement at a position, counted from the smallest.
     *
     * <pre>{@code
     * List<Object> fastest = client.tdigest().byRank("latency:checkout", 0);
     * }</pre>
     *
     * @param key the digest
     * @param ranks the positions, counted from 0
     * @return one number as {@code byte[]} text per position; {@code inf} for a position after the
     *     last one
     */
    public List<Object> byRank(String key, long... ranks) {
        return longs("TDIGEST.BYRANK", key, ranks);
    }

    /**
     * Estimates the measurement at a position, counted from the largest.
     *
     * <pre>{@code
     * List<Object> slowest = client.tdigest().byReverseRank("latency:checkout", 0);
     * }</pre>
     *
     * @param key the digest
     * @param ranks the positions, counted from 0
     * @return one number as {@code byte[]} text per position
     */
    public List<Object> byReverseRank(String key, long... ranks) {
        return longs("TDIGEST.BYREVRANK", key, ranks);
    }

    /**
     * Estimates the average without the smallest and largest measurements.
     *
     * <p>The average of the middle 80%:
     *
     * <pre>{@code
     * double typicalMs = client.tdigest().trimmedMean("latency:checkout", 0.1, 0.9);
     * }</pre>
     *
     * @param key the digest
     * @param low leave out this share at the bottom, from 0 to 1
     * @param high leave out everything above this share; must be more than {@code low}
     * @return the average
     * @throws FerricStoreException if the digest does not exist or is empty; for an empty one the
     *     server answers {@code nan}, which this method does not accept
     */
    public double trimmedMean(String key, double low, double high) {
        return Resp.decimal(client.command("TDIGEST.TRIMMED_MEAN", key, low, high));
    }

    /**
     * Returns the smallest measurement.
     *
     * <pre>{@code
     * double fastestMs = client.tdigest().min("latency:checkout");
     * }</pre>
     *
     * @param key the digest
     * @return the smallest number that was added
     * @throws FerricStoreException if the digest does not exist or is empty; for an empty one the
     *     server answers {@code nan}, which this method does not accept
     */
    public double min(String key) {
        return Resp.decimal(client.command("TDIGEST.MIN", key));
    }

    /**
     * Returns the largest measurement.
     *
     * <pre>{@code
     * double slowestMs = client.tdigest().max("latency:checkout");
     * }</pre>
     *
     * @param key the digest
     * @return the largest number that was added
     * @throws FerricStoreException if the digest does not exist or is empty; for an empty one the
     *     server answers {@code nan}, which this method does not accept
     */
    public double max(String key) {
        return Resp.decimal(client.command("TDIGEST.MAX", key));
    }

    /**
     * Combines several digests into one.
     *
     * <p>One digest for all web servers:
     *
     * <pre>{@code
     * client.tdigest().merge("{latency}:all", 2, "{latency}:web-1", "{latency}:web-2");
     * }</pre>
     *
     * @param destination where to store the result, created when it does not exist; what it already
     *     holds is kept unless you pass {@code "OVERRIDE"}
     * @param numKeys how many source keys follow
     * @param sourceAndOptions the source keys, then optionally {@code "COMPRESSION", number} and
     *     {@code "OVERRIDE"}
     * @return {@code true} once stored
     */
    public boolean merge(String destination, int numKeys, Object... sourceAndOptions) {
        List<Object> args = CommandArgs.args("TDIGEST.MERGE", destination, numKeys);
        args.addAll(List.of(sourceAndOptions));
        return CommandArgs.ok(client.command(args));
    }

    /**
     * Describes a digest: its settings, its size and how much it holds.
     *
     * <pre>{@code
     * List<?> namesAndValues = (List<?>) client.tdigest().info("latency:checkout");
     * }</pre>
     *
     * @param key the digest
     * @return a flat list with names as {@code byte[]} and values in turn, such as {@code
     *     Compression} and {@code Memory usage}
     */
    public Object info(String key) {
        return client.command("TDIGEST.INFO", key);
    }

    private List<Object> doubles(String command, String key, double... values) {
        List<Object> args = CommandArgs.args(command, key);
        for (double value : values) {
            args.add(value);
        }
        return Resp.list(client.command(args));
    }

    private List<Object> longs(String command, String key, long... values) {
        List<Object> args = CommandArgs.args(command, key);
        for (long value : values) {
            args.add(value);
        }
        return Resp.list(client.command(args));
    }
}
