package com.ferricstore;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

public final class QueueWorker {
    private final FerricStoreClient client;
    private final String type;
    private final String state;
    private final String worker;
    private final int batchSize;
    private final int concurrency;
    private final boolean virtualThreads;
    private final ExecutorService executor;
    private final String partitionKey;
    private final ClaimPreference preference;

    QueueWorker(FerricStoreClient client, String type, String state, String worker) {
        this(
                client,
                type,
                state,
                worker,
                WorkerExecutors.DEFAULT_BATCH_SIZE,
                1,
                false,
                null,
                null,
                ClaimPreference.NONE);
    }

    private QueueWorker(
            FerricStoreClient client,
            String type,
            String state,
            String worker,
            int batchSize,
            int concurrency,
            boolean virtualThreads,
            ExecutorService executor,
            String partitionKey,
            ClaimPreference preference) {
        this.client = client;
        this.type = type;
        this.state = state;
        this.worker = worker;
        this.batchSize = batchSize;
        this.concurrency = concurrency;
        this.virtualThreads = virtualThreads;
        this.executor = executor;
        this.partitionKey = partitionKey;
        this.preference = preference;
    }

    public QueueWorker batchSize(int batchSize) {
        WorkerExecutors.requirePositive("batchSize", batchSize);
        return new QueueWorker(
                client,
                type,
                state,
                worker,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                partitionKey,
                preference);
    }

    public QueueWorker concurrency(int concurrency) {
        WorkerExecutors.requirePositive("concurrency", concurrency);
        return new QueueWorker(
                client,
                type,
                state,
                worker,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                partitionKey,
                preference);
    }

    public QueueWorker virtualThreads() {
        return new QueueWorker(
                client,
                type,
                state,
                worker,
                batchSize,
                concurrency,
                true,
                null,
                partitionKey,
                preference);
    }

    public QueueWorker executor(ExecutorService executor) {
        if (executor == null) {
            throw new IllegalArgumentException("executor cannot be null");
        }
        return new QueueWorker(
                client,
                type,
                state,
                worker,
                batchSize,
                concurrency,
                false,
                executor,
                partitionKey,
                preference);
    }

    /** Takes Flows only from this partition; {@code ANY} takes them from every partition. */
    public QueueWorker partitionKey(String value) {
        FlowValidation.requireText(value, "partitionKey");
        return new QueueWorker(
                client,
                type,
                state,
                worker,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                value,
                preference);
    }

    /**
     * Takes Flows from these partitions first, best first; the others follow once those have none
     * due ({@code ferricstore2} 0.2.12+). At most 16, each one the worker claims from: use {@link
     * #partitionKey(String)} with {@code ANY}.
     */
    public QueueWorker preferPartitions(List<String> partitions) {
        return prefer(ClaimPreference.of(partitions, preference.windowMs()));
    }

    /**
     * Like {@link #preferPartitions(List)}, for a worker whose preference changes: {@code
     * partitions} is asked before each claim. Null or empty prefers nothing in that claim.
     */
    public QueueWorker preferPartitions(Supplier<List<String>> partitions) {
        return prefer(new ClaimPreference(partitions, preference.windowMs()));
    }

    /**
     * Bounds the preference: no Flow is passed over for a preferred one that fell due this many
     * milliseconds or more after it. The server's default is 60,000.
     */
    public QueueWorker preferWindowMs(long value) {
        return prefer(new ClaimPreference(preference.partitions(), value));
    }

    private QueueWorker prefer(ClaimPreference next) {
        return new QueueWorker(
                client,
                type,
                state,
                worker,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                partitionKey,
                next);
    }

    public QueueWorkerResult runOnce(QueueHandler handler) {
        try (QueueWorkerSession session = openSession(handler)) {
            return session.runOnce();
        }
    }

    public QueueWorkerSession openSession(QueueHandler handler) {
        return new QueueWorkerSession(
                this, Objects.requireNonNull(handler, "handler cannot be null"));
    }

    WorkerExecutorLease openExecutorLease() {
        return WorkerExecutorLease.create(concurrency, virtualThreads, executor);
    }

    HeldFlows holdFlows() {
        return new HeldFlows(client);
    }

    QueueWorkerResult runOnce(
            QueueHandler handler, WorkerExecutorLease executorLease, HeldFlows flows) {
        int claimed = 0;
        int completed = 0;
        int retried = 0;
        int failed = 0;
        int released = 0;
        while (claimed < batchSize) {
            int claimLimit = Math.min(concurrency, batchSize - claimed);
            List<HeldFlows.Held> jobs = flows.claim(() -> claim(claimLimit));
            if (jobs.isEmpty()) {
                break;
            }
            List<JobResult> results =
                    WorkerExecutors.run(
                            jobs, concurrency, executorLease, job -> apply(job, handler));
            claimed += jobs.size();
            completed += count(results, JobResult.COMPLETED);
            retried += count(results, JobResult.RETRIED);
            failed += count(results, JobResult.FAILED);
            released += count(results, JobResult.RELEASED);
            if (jobs.size() < claimLimit) {
                break;
            }
        }
        return new QueueWorkerResult(claimed, completed, retried, failed, released);
    }

    private List<FlowRecord> claim(int limit) {
        List<FlowRecord> jobs =
                client.claimDue(
                        preference
                                .addTo(
                                        ClaimDueOptions.builder(type, worker)
                                                .state(state)
                                                .partitionKey(partitionKey)
                                                .payload(true)
                                                .limit(limit))
                                .build());
        if (jobs.size() > limit) {
            throw new FerricStoreException("FLOW.CLAIM_DUE returned more jobs than requested");
        }
        return jobs;
    }

    private JobResult apply(HeldFlows.Held flow, QueueHandler handler) {
        if (!flow.start()) {
            return JobResult.HANDED_BACK;
        }
        try {
            Object result;
            try {
                result = handler.handle(flow.job());
            } catch (Exception failure) {
                return flow.finish() ? settleFailure(flow.job(), failure) : JobResult.HANDED_BACK;
            }
            return flow.finish() ? settle(flow.job(), result) : JobResult.HANDED_BACK;
        } finally {
            flow.leave();
        }
    }

    private JobResult settleFailure(FlowRecord job, Exception failure) {
        if (failure instanceof java.util.concurrent.CancellationException cancellation) {
            throw cancellation;
        }
        if (failure instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            throw new FerricStoreException(
                    "queue handler was interrupted; no retry was written", failure);
        }
        client.retry(
                RetryOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
                        .partitionKey(job.partitionKey())
                        .error(errorPayload(failure))
                        .build());
        return JobResult.RETRIED;
    }

    private JobResult settle(FlowRecord job, Object result) {
        Outcome outcome = result instanceof Outcome typed ? typed : Outcomes.complete(result);
        if (outcome instanceof CompleteOutcome complete) {
            client.complete(
                    CompleteOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
                            .partitionKey(job.partitionKey())
                            .result(complete.result())
                            .payload(complete.payload())
                            .build());
            return JobResult.COMPLETED;
        }
        if (outcome instanceof RetryOutcome retry) {
            client.retry(
                    RetryOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
                            .partitionKey(job.partitionKey())
                            .error(retry.error())
                            .payload(retry.payload())
                            .build());
            return JobResult.RETRIED;
        }
        if (outcome instanceof FailOutcome fail) {
            client.fail(
                    FailOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
                            .partitionKey(job.partitionKey())
                            .error(fail.error())
                            .payload(fail.payload())
                            .build());
            return JobResult.FAILED;
        }
        if (outcome instanceof ReleaseOutcome release) {
            ClaimedItem claim =
                    new ClaimedItem(
                            job.id(), job.leaseToken(), job.fencingToken(), job.partitionKey());
            return FlowReleases.release(client, claim, release)
                    ? JobResult.RELEASED
                    : JobResult.HANDED_BACK;
        }
        throw new FerricStoreException("Queue handlers cannot return transition outcomes");
    }

    private static int count(List<JobResult> results, JobResult expected) {
        return (int) results.stream().filter(result -> result == expected).count();
    }

    private static Map<String, String> errorPayload(Exception e) {
        return Map.of("message", String.valueOf(e.getMessage()), "type", e.getClass().getName());
    }

    private enum JobResult {
        COMPLETED,
        RETRIED,
        FAILED,
        RELEASED,
        // The Flow is no longer this worker's; it is not counted.
        HANDED_BACK
    }
}
