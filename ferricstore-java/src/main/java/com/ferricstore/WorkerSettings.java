package com.ferricstore;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;

/**
 * What a worker was told, the same for both kinds. Each change makes new settings.
 *
 * @param reclaimExpired {@code null} leaves it to the server
 * @param blockMs how long one poll waits for work, 0 for not at all
 * @param renewLease whether a lease is kept while its handler runs
 * @param onLoginExpiring optional callback invoked once when automatic temporary-login self-renewal
 *     triggers graceful drain
 * @param workerPool optional opt-in worker heartbeat pool ({@code null} by default)
 */
record WorkerSettings(
        int batchSize,
        int concurrency,
        boolean virtualThreads,
        ExecutorService executor,
        long leaseMs,
        boolean renewLease,
        long blockMs,
        Boolean reclaimExpired,
        String partitionKey,
        ClaimPreference preference,
        Consumer<LoginExpiringEvent> onLoginExpiring,
        WorkerPoolOptions workerPool) {
    static final WorkerSettings DEFAULTS =
            new WorkerSettings(
                    WorkerExecutors.DEFAULT_BATCH_SIZE,
                    1,
                    false,
                    null,
                    30_000,
                    true,
                    0,
                    null,
                    null,
                    ClaimPreference.NONE,
                    null,
                    null);

    WorkerSettings {
        WorkerExecutors.requirePositive("batchSize", batchSize);
        WorkerExecutors.requirePositive("concurrency", concurrency);
        FlowValidation.requirePositive(leaseMs, "leaseMs");
        FlowValidation.requireNonNegative(blockMs, "blockMs");
        if (workerPool != null && preference.explicitPartitions()) {
            throw new IllegalArgumentException(
                    "workerPool cannot be combined with explicit preferPartitions");
        }
    }

    WorkerSettings withBatchSize(int value) {
        return with(value, concurrency, virtualThreads, executor, leaseMs, renewLease);
    }

    WorkerSettings withConcurrency(int value) {
        return with(batchSize, value, virtualThreads, executor, leaseMs, renewLease);
    }

    WorkerSettings withVirtualThreads() {
        return with(batchSize, concurrency, true, null, leaseMs, renewLease);
    }

    WorkerSettings withExecutor(ExecutorService value) {
        if (value == null) {
            throw new IllegalArgumentException("executor cannot be null");
        }
        return with(batchSize, concurrency, false, value, leaseMs, renewLease);
    }

    WorkerSettings withLeaseMs(long value) {
        return with(batchSize, concurrency, virtualThreads, executor, value, renewLease);
    }

    WorkerSettings withRenewLease(boolean value) {
        return with(batchSize, concurrency, virtualThreads, executor, leaseMs, value);
    }

    WorkerSettings withBlockMs(long value) {
        return asking(value, reclaimExpired, partitionKey, preference);
    }

    WorkerSettings withReclaimExpired(boolean value) {
        return asking(blockMs, value, partitionKey, preference);
    }

    WorkerSettings withPartitionKey(String value) {
        FlowValidation.requireText(value, "partitionKey");
        return asking(blockMs, reclaimExpired, value, preference);
    }

    WorkerSettings withPreference(ClaimPreference value) {
        if (workerPool != null && value.explicitPartitions()) {
            throw new IllegalArgumentException(
                    "preferPartitions cannot be combined with workerPool");
        }
        return asking(blockMs, reclaimExpired, partitionKey, value);
    }

    WorkerSettings withOnLoginExpiring(Consumer<LoginExpiringEvent> value) {
        return new WorkerSettings(
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                leaseMs,
                renewLease,
                blockMs,
                reclaimExpired,
                partitionKey,
                preference,
                value,
                workerPool);
    }

    WorkerSettings withWorkerPool(WorkerPoolOptions value) {
        if (value != null && preference.explicitPartitions()) {
            throw new IllegalArgumentException(
                    "workerPool cannot be combined with explicit preferPartitions");
        }
        return new WorkerSettings(
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                leaseMs,
                renewLease,
                blockMs,
                reclaimExpired,
                partitionKey,
                preference,
                onLoginExpiring,
                value);
    }

    WorkerExecutorLease openExecutorLease() {
        return WorkerExecutorLease.create(concurrency, virtualThreads, executor);
    }

    HeldFlows holdFlows(FerricStoreClient client) {
        return new HeldFlows(client, leaseMs, renewLease);
    }

    /** The claim these settings describe; the caller adds which states it wants. */
    ClaimDueOptions.Builder claim(
            String type,
            String worker,
            int limit,
            WorkerPoolHeartbeat heartbeat,
            List<String> resolvedStates) {
        String effectivePartition =
                partitionKey == null && heartbeat != null ? "ANY" : partitionKey;
        ClaimDueOptions.Builder claim =
                ClaimDueOptions.builder(type, worker)
                        .partitionKey(effectivePartition)
                        .payload(true)
                        .leaseMs(leaseMs)
                        .limit(limit);
        if (reclaimExpired != null) {
            claim.reclaimExpired(reclaimExpired);
        }
        List<String> states = resolvedStates != null ? resolvedStates : preference.currentStates();
        List<String> poolPartitions =
                heartbeat != null ? heartbeat.assignedPartitions(states) : null;
        return preference.addTo(claim, poolPartitions, states);
    }

    private WorkerSettings with(
            int newBatchSize,
            int newConcurrency,
            boolean newVirtualThreads,
            ExecutorService newExecutor,
            long newLeaseMs,
            boolean newRenewLease) {
        return new WorkerSettings(
                newBatchSize,
                newConcurrency,
                newVirtualThreads,
                newExecutor,
                newLeaseMs,
                newRenewLease,
                blockMs,
                reclaimExpired,
                partitionKey,
                preference,
                onLoginExpiring,
                workerPool);
    }

    private WorkerSettings asking(
            long newBlockMs,
            Boolean newReclaimExpired,
            String newPartitionKey,
            ClaimPreference newPreference) {
        return new WorkerSettings(
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                leaseMs,
                renewLease,
                newBlockMs,
                newReclaimExpired,
                newPartitionKey,
                newPreference,
                onLoginExpiring,
                workerPool);
    }
}
