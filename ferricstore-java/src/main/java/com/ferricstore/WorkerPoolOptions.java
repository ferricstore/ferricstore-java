package com.ferricstore;

import java.util.List;

/**
 * Opt-in worker pool configuration for {@link QueueWorker}, {@link WorkflowWorker}, and {@link
 * PushSubscriptionOptions} ({@code ferricstore2} 0.2.18+).
 *
 * <p>Worker heartbeats are off by default so existing workers send zero heartbeat commands. When
 * configured, the worker sends an initial {@code FLOW.WORKER_HEARTBEAT} on start (failing fast on
 * servers older than 0.2.18), repeats every {@code ttlMs / 3}, supplies the server-assigned
 * partitions as {@code preferPartitions} (sliced to {@code min(16, 64 / max(1,
 * preferStates.size()))}), and sends {@code FLOW.WORKER_LEAVE} after finishing or releasing held
 * Flows on close or drain.
 *
 * <pre>{@code
 * WorkerPoolOptions pool = WorkerPoolOptions
 *         .builder("render", List.of("anime", "photo", "comic", "sketch"))
 *         .ttlMs(30_000)
 *         .build();
 * QueueWorker worker = new QueueClient(client)
 *         .queue("render")
 *         .worker("gpu-1")
 *         .partitionKey("ANY")
 *         .workerPool(pool);
 * }</pre>
 *
 * @param pool the worker pool name, 1 to 256 UTF-8 bytes
 * @param partitionKeys partitions this worker can serve, 1 to 1,024 non-empty names of at most 256
 *     UTF-8 bytes each
 * @param ttlMs optional heartbeat TTL from 1,000 to 600,000 ms; {@code null} uses 30,000 ms
 * @param worker optional worker identity for heartbeats, 1 to 256 UTF-8 bytes; {@code null}
 *     generates a unique name per worker instance
 */
public record WorkerPoolOptions(
        String pool, List<String> partitionKeys, Long ttlMs, String worker) {
    /**
     * Validates all fields and copies {@code partitionKeys}.
     *
     * @throws IllegalArgumentException if any field is invalid or out of range
     */
    public WorkerPoolOptions {
        WorkerHeartbeats.requireName(pool, "pool");
        partitionKeys = WorkerHeartbeats.requirePartitionKeys(partitionKeys);
        WorkerHeartbeats.requireOptionalTtlMs(ttlMs);
        if (worker != null) {
            WorkerHeartbeats.requireName(worker, "worker");
        }
    }

    /**
     * Creates pool options with the default 30,000 ms TTL and a unique per-instance worker name.
     *
     * <pre>{@code
     * WorkerPoolOptions pool = new WorkerPoolOptions("render", List.of("anime", "photo"));
     * }</pre>
     *
     * @param pool the worker pool name, 1 to 256 UTF-8 bytes
     * @param partitionKeys 1 to 1,024 partitions this worker can serve
     */
    public WorkerPoolOptions(String pool, List<String> partitionKeys) {
        this(pool, partitionKeys, null, null);
    }

    /**
     * Effective heartbeat TTL in milliseconds ({@link WorkerHeartbeatOptions#DEFAULT_TTL_MS} when
     * {@code ttlMs} is {@code null}).
     *
     * @return heartbeat TTL in milliseconds
     */
    public long effectiveTtlMs() {
        return ttlMs == null ? WorkerHeartbeatOptions.DEFAULT_TTL_MS : ttlMs;
    }

    /**
     * Starts a builder for {@link WorkerPoolOptions}.
     *
     * <pre>{@code
     * WorkerPoolOptions pool = WorkerPoolOptions.builder("render", List.of("anime", "photo"))
     *         .ttlMs(15_000)
     *         .worker("gpu-1")
     *         .build();
     * }</pre>
     *
     * @param pool the worker pool name, 1 to 256 UTF-8 bytes
     * @param partitionKeys 1 to 1,024 partitions this worker can serve
     * @return a new builder
     */
    public static Builder builder(String pool, List<String> partitionKeys) {
        return new Builder(pool, partitionKeys);
    }

    /**
     * Collects settings for {@link WorkerPoolOptions}.
     *
     * <pre>{@code
     * WorkerPoolOptions.builder("render", List.of("anime", "photo"))
     *         .ttlMs(30_000)
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String pool;
        private final List<String> partitionKeys;
        private Long ttlMs;
        private String worker;

        private Builder(String pool, List<String> partitionKeys) {
            this.pool = pool;
            this.partitionKeys = partitionKeys;
        }

        /**
         * Sets the heartbeat TTL in milliseconds. Periodic heartbeats are sent every {@code ttlMs /
         * 3}.
         *
         * @param value between 1,000 and 600,000 ms
         * @return this builder
         * @throws IllegalArgumentException if {@code value} is outside 1,000..600,000
         */
        public Builder ttlMs(long value) {
            WorkerHeartbeats.requireOptionalTtlMs(value);
            this.ttlMs = value;
            return this;
        }

        /**
         * Sets an explicit worker name for heartbeats instead of generating a unique name per
         * worker instance.
         *
         * @param value worker name, 1 to 256 UTF-8 bytes, or {@code null} for a unique generated
         *     name
         * @return this builder
         * @throws IllegalArgumentException if non-null and blank or longer than 256 UTF-8 bytes
         */
        public Builder worker(String value) {
            if (value != null) {
                WorkerHeartbeats.requireName(value, "worker");
            }
            this.worker = value;
            return this;
        }

        /**
         * Builds the pool options.
         *
         * @return validated worker pool options
         */
        public WorkerPoolOptions build() {
            return new WorkerPoolOptions(pool, partitionKeys, ttlMs, worker);
        }
    }
}
