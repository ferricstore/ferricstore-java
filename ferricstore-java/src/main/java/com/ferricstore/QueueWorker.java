package com.ferricstore;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

/**
 * Takes jobs out of a queue and gives them to your {@link QueueHandler}: claims them, runs the
 * handler, reports the result, and reports a failed try when the handler throws. Get it from {@link
 * Queue#worker(String)}.
 *
 * <p>Three things to know:
 *
 * <ul>
 *   <li>It does not wait for work. {@link #runOnce(QueueHandler)} returns at once when nothing is
 *       due, so pause in your loop.
 *   <li>Each job is held for 30 seconds, and the worker does not extend that. For longer jobs call
 *       {@link FerricStoreClient#extendLease} from the handler, or use a {@link WorkflowWorker},
 *       whose lease you can choose.
 *   <li>It takes only jobs without a partition, which is what {@link Queue#enqueue(String, Object)}
 *       makes. For others set {@link #partitionKey(String)}.
 * </ul>
 *
 * <p>The settings do not change a worker: each gives you a new one.
 *
 * <p>A complete worker process. A client does not repair a lost connection, so the outer loop makes
 * a new one:
 *
 * <pre>{@code
 * while (running()) {
 *     try (FerricStoreClient connection =
 *                     FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec());
 *             QueueWorkerSession session = new QueueClient(connection)
 *                     .queue("send-email")
 *                     .worker("mailer-1")
 *                     .concurrency(8)
 *                     .openSession(mail -> "sent")) {
 *         while (running()) {
 *             if (session.runOnce().claimed() == 0) {
 *                 Thread.sleep(500);
 *             }
 *         }
 *     } catch (FerricStoreException problem) {
 *         System.err.println("connecting again soon: " + problem.getMessage());
 *         Thread.sleep(2_000);
 *     }
 * }
 * }</pre>
 */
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

    /**
     * How many jobs one {@link #runOnce(QueueHandler)} handles at most. It claims only as many at a
     * time as it can start at once, so a high number does no harm to other workers.
     *
     * <p>A cron job that sends at most 500 mails each time it runs:
     *
     * <pre>{@code
     * QueueWorker mailer = new QueueClient(client).queue("send-email").worker("mailer-1")
     *         .concurrency(20)
     *         .batchSize(500);
     * System.out.println(mailer.runOnce(mail -> "sent"));
     * }</pre>
     *
     * @param batchSize 1 or more; the default is 100
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the number is not positive
     */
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

    /**
     * How many jobs run at the same time, each on a thread of its own. The next ones are claimed
     * when all of them have ended.
     *
     * <p>The partner allows 16 connections, so call it for 16 jobs at a time:
     *
     * <pre>{@code
     * QueueWorker caller = new QueueClient(client).queue("call-partner").worker("caller-1")
     *         .concurrency(16);
     * }</pre>
     *
     * @param concurrency 1 or more; the default is 1
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the number is not positive
     */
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

    /**
     * Runs handlers on virtual threads, which is right for many jobs that mostly wait for other
     * systems. It replaces an {@link #executor(ExecutorService)}.
     *
     * @return a new worker with this setting; the one you called stays as it is. Opening a session
     *     throws {@link UnsupportedOperationException} on Java older than 21
     */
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

    /**
     * Runs handlers on a pool of yours. The worker does not close it.
     *
     * <p>Share the pool that the rest of the program uses for pictures:
     *
     * <pre>{@code
     * ExecutorService pictures = Executors.newFixedThreadPool(8);
     * QueueWorker resizer = new QueueClient(client).queue("resize-photo").worker("resizer-1")
     *         .concurrency(8)
     *         .executor(pictures);
     * resizer.runOnce(photo -> "resized");
     * pictures.shutdown();
     * }</pre>
     *
     * @param executor the pool; it must hand the work to another thread and not run it in the
     *     calling one
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the pool is {@code null}
     */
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

    /**
     * Takes jobs only from one partition. Without it the worker sees only jobs that were created
     * without a partition.
     *
     * <p>One worker for all customers, and one that only the largest customer gets:
     *
     * <pre>{@code
     * Queue videos = new QueueClient(client).queue("encode-video");
     * QueueWorker everybody = videos.worker("encoder-1").partitionKey("ANY");
     * QueueWorker reserved = videos.worker("encoder-2").partitionKey("customer-7");
     * }</pre>
     *
     * @param value the partition key; {@code "ANY"} takes jobs from all partitions
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the key is blank
     */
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
     * Takes jobs from these partitions first and from the others when those have nothing due. Use
     * it when changing costs time, such as a GPU that has one model loaded. Needs ferricstore2
     * 0.2.12 or newer.
     *
     * <pre>{@code
     * QueueWorker painter = new QueueClient(client).queue("paint").worker("gpu-1")
     *         .partitionKey("ANY")
     *         .preferPartitions(List.of("model-large"));
     * }</pre>
     *
     * @param partitions up to 16 partitions, the best first, all of them within {@link
     *     #partitionKey(String)}; empty for no preference
     * @return a new worker with this setting; the one you called stays as it is
     */
    public QueueWorker preferPartitions(List<String> partitions) {
        return prefer(ClaimPreference.of(partitions, preference.windowMs()));
    }

    /**
     * Takes jobs first from partitions that change while the worker runs, such as those of the
     * model that is loaded now. Needs ferricstore2 0.2.12 or newer.
     *
     * <pre>{@code
     * String[] loaded = {"model-small"};
     * QueueWorker painter = new QueueClient(client).queue("paint").worker("gpu-1")
     *         .partitionKey("ANY")
     *         .preferPartitions(() -> List.of(loaded[0]));
     * }</pre>
     *
     * @param partitions asked before each claim; {@code null} or an empty list means no preference
     *     this time
     * @return a new worker with this setting; the one you called stays as it is
     */
    public QueueWorker preferPartitions(Supplier<List<String>> partitions) {
        return prefer(new ClaimPreference(partitions, preference.windowMs()));
    }

    /**
     * Limits the preference, so other jobs do not wait for ever: a job is not passed over for a
     * preferred one that became due this much later.
     *
     * <p>Prefer the model that is loaded, but let nobody wait ten seconds longer for it:
     *
     * <pre>{@code
     * QueueWorker painter = new QueueClient(client).queue("paint").worker("gpu-1")
     *         .partitionKey("ANY")
     *         .preferPartitions(List.of("model:llama"))
     *         .preferWindowMs(10_000);
     * }</pre>
     *
     * @param value milliseconds; the server's default is 60,000
     * @return a new worker with this setting; the one you called stays as it is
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

    /**
     * Handles the jobs that are ready now and returns: for a cron job, a test or a script. A worker
     * that runs for long opens a session, which keeps its threads.
     *
     * <pre>{@code
     * QueueWorkerResult done = new QueueClient(client).queue("send-email").worker("mailer-1")
     *         .runOnce(mail -> {
     *             sendEmail(String.valueOf(mail.payload()));
     *             return "sent";
     *         });
     * System.out.println(done);
     * }</pre>
     *
     * @param handler your code for one job
     * @return how many jobs were claimed, and how they ended; all 0 when nothing was due
     * @throws StaleLeaseException if a job took longer than its lease and another worker has it.
     *     The other jobs of the round were handled
     * @throws FerricStoreException if the server could not be asked, or a handler was interrupted
     */
    public QueueWorkerResult runOnce(QueueHandler handler) {
        try (QueueWorkerSession session = openSession(handler)) {
            return session.runOnce();
        }
    }

    /**
     * Opens a worker that runs until you close it.
     *
     * <pre>{@code
     * try (QueueWorkerSession session = new QueueClient(client).queue("send-email")
     *         .worker("mailer-1").openSession(mail -> "sent")) {
     *     session.runOnce();
     * }
     * }</pre>
     *
     * @param handler your code for one job; with a {@link #concurrency(int)} above 1 it is called
     *     by several threads at once
     * @return the session; close or drain it when you stop
     * @throws UnsupportedOperationException if {@link #virtualThreads()} is set on Java older than
     *     21
     */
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
