package com.ferricstore;

/**
 * Options for {@link FerricStoreClient#listWorkers(ListWorkersOptions)} ({@code FLOW.WORKERS},
 * {@code ferricstore2} 0.2.18+).
 *
 * <pre>{@code
 * WorkerPoolList pool = client.listWorkers(
 *         ListWorkersOptions.builder("render").limit(50).build());
 * System.out.println(pool.count() + " workers in pool");
 * }</pre>
 *
 * @param pool the worker pool name, 1 to 256 UTF-8 bytes
 * @param limit maximum number of workers to return, from 1 to 1,000; {@code null} uses the server
 *     default of 100
 */
public record ListWorkersOptions(String pool, Integer limit) {
    /** Default number of workers returned when {@code limit} is omitted. */
    public static final int DEFAULT_LIMIT = 100;

    /** Maximum number of workers returned in a single {@code FLOW.WORKERS} reply. */
    public static final int MAX_LIMIT = 1_000;

    /**
     * Validates {@code pool} and {@code limit}.
     *
     * @throws IllegalArgumentException if {@code pool} is invalid or {@code limit} is outside
     *     1..1,000
     */
    public ListWorkersOptions {
        WorkerHeartbeats.requireName(pool, "pool");
        WorkerHeartbeats.requireOptionalLimit(limit);
    }

    /**
     * Creates options using the server's default limit of 100 workers.
     *
     * <pre>{@code
     * WorkerPoolList pool = client.listWorkers(new ListWorkersOptions("render"));
     * }</pre>
     *
     * @param pool the worker pool name, 1 to 256 UTF-8 bytes
     */
    public ListWorkersOptions(String pool) {
        this(pool, null);
    }

    /**
     * Starts a builder for {@link ListWorkersOptions}.
     *
     * <pre>{@code
     * ListWorkersOptions options = ListWorkersOptions.builder("render").limit(20).build();
     * }</pre>
     *
     * @param pool the worker pool name, 1 to 256 UTF-8 bytes
     * @return a new builder
     */
    public static Builder builder(String pool) {
        return new Builder(pool);
    }

    /**
     * Collects settings for {@link ListWorkersOptions}.
     *
     * <pre>{@code
     * ListWorkersOptions.builder("render").limit(100).build();
     * }</pre>
     */
    public static final class Builder {
        private final String pool;
        private Integer limit;

        private Builder(String pool) {
            this.pool = pool;
        }

        /**
         * Sets the maximum number of workers returned.
         *
         * @param value between 1 and {@value ListWorkersOptions#MAX_LIMIT}
         * @return this builder
         * @throws IllegalArgumentException if {@code value} is outside 1..1,000
         */
        public Builder limit(int value) {
            WorkerHeartbeats.requireOptionalLimit(value);
            this.limit = value;
            return this;
        }

        /**
         * Builds the options.
         *
         * @return validated list-workers options
         */
        public ListWorkersOptions build() {
            return new ListWorkersOptions(pool, limit);
        }
    }
}
