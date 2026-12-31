package com.ferricstore;

import java.util.List;

/**
 * Options for {@link FerricStoreClient#workerHeartbeat(WorkerHeartbeatOptions)} ({@code
 * FLOW.WORKER_HEARTBEAT}, {@code ferricstore2} 0.2.18+).
 *
 * <p>A worker reports that it is alive in a {@code pool} and lists the partitions it can take work
 * from. The server returns the subset assigned to this worker via rendezvous hashing.
 *
 * <pre>{@code
 * WorkerHeartbeatResult beat = client.workerHeartbeat(
 *         WorkerHeartbeatOptions.builder("render", "gpu-1", List.of("anime", "photo", "comic"))
 *                 .ttlMs(30_000)
 *                 .build());
 * System.out.println("prefer " + beat.assignedPartitions());
 * }</pre>
 *
 * @param pool the worker pool name, 1 to 256 UTF-8 bytes
 * @param worker this worker's unique name within the pool, 1 to 256 UTF-8 bytes
 * @param partitionKeys partitions this worker can serve, 1 to 1,024 non-empty names of at most 256
 *     UTF-8 bytes each
 * @param ttlMs how long this worker counts as alive without another heartbeat, from 1,000 to
 *     600,000 ms; {@code null} uses the server default of 30,000 ms
 */
public record WorkerHeartbeatOptions(
        String pool, String worker, List<String> partitionKeys, Long ttlMs) {
    /** Maximum UTF-8 byte length of a pool, worker, or partition name. */
    public static final int MAX_NAME_BYTES = 256;

    /** Maximum number of partition keys in a single heartbeat. */
    public static final int MAX_PARTITIONS = 1_024;

    /** Minimum heartbeat TTL in milliseconds. */
    public static final long MIN_TTL_MS = 1_000L;

    /** Maximum heartbeat TTL in milliseconds. */
    public static final long MAX_TTL_MS = 600_000L;

    /** Default heartbeat TTL in milliseconds when {@code ttlMs} is omitted. */
    public static final long DEFAULT_TTL_MS = 30_000L;

    /**
     * Validates the pool, worker, partition list, and TTL, and copies {@code partitionKeys}.
     *
     * @throws IllegalArgumentException if any field is blank, out of range, or exceeds byte limits
     */
    public WorkerHeartbeatOptions {
        WorkerHeartbeats.requireName(pool, "pool");
        WorkerHeartbeats.requireName(worker, "worker");
        partitionKeys = WorkerHeartbeats.requirePartitionKeys(partitionKeys);
        WorkerHeartbeats.requireOptionalTtlMs(ttlMs);
    }

    /**
     * Creates heartbeat options using the server's default 30,000 ms TTL.
     *
     * <pre>{@code
     * WorkerHeartbeatOptions options =
     *         new WorkerHeartbeatOptions("render", "gpu-1", List.of("anime", "photo"));
     * }</pre>
     *
     * @param pool the worker pool name, 1 to 256 UTF-8 bytes
     * @param worker this worker's name within the pool, 1 to 256 UTF-8 bytes
     * @param partitionKeys 1 to 1,024 partitions this worker can serve
     */
    public WorkerHeartbeatOptions(String pool, String worker, List<String> partitionKeys) {
        this(pool, worker, partitionKeys, null);
    }

    /**
     * Starts a builder for heartbeat options.
     *
     * <pre>{@code
     * WorkerHeartbeatOptions options = WorkerHeartbeatOptions
     *         .builder("render", "gpu-1", List.of("anime", "photo"))
     *         .ttlMs(15_000)
     *         .build();
     * }</pre>
     *
     * @param pool the worker pool name, 1 to 256 UTF-8 bytes
     * @param worker this worker's name within the pool, 1 to 256 UTF-8 bytes
     * @param partitionKeys 1 to 1,024 partitions this worker can serve
     * @return a new builder
     */
    public static Builder builder(String pool, String worker, List<String> partitionKeys) {
        return new Builder(pool, worker, partitionKeys);
    }

    /**
     * Collects settings for {@link WorkerHeartbeatOptions}.
     *
     * <pre>{@code
     * WorkerHeartbeatOptions.builder("render", "gpu-1", List.of("anime", "photo"))
     *         .ttlMs(30_000)
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String pool;
        private final String worker;
        private final List<String> partitionKeys;
        private Long ttlMs;

        private Builder(String pool, String worker, List<String> partitionKeys) {
            this.pool = pool;
            this.worker = worker;
            this.partitionKeys = partitionKeys;
        }

        /**
         * Sets how long the server considers this worker alive without another heartbeat.
         *
         * @param value milliseconds, from {@value WorkerHeartbeatOptions#MIN_TTL_MS} to {@value
         *     WorkerHeartbeatOptions#MAX_TTL_MS}
         * @return this builder
         * @throws IllegalArgumentException if {@code value} is outside 1,000..600,000
         */
        public Builder ttlMs(long value) {
            WorkerHeartbeats.requireOptionalTtlMs(value);
            this.ttlMs = value;
            return this;
        }

        /**
         * Builds the options.
         *
         * @return validated heartbeat options
         */
        public WorkerHeartbeatOptions build() {
            return new WorkerHeartbeatOptions(pool, worker, partitionKeys, ttlMs);
        }
    }
}
