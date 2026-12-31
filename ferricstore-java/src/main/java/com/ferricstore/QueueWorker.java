package com.ferricstore;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Takes jobs out of a queue and gives them to your {@link QueueHandler}: claims them, runs the
 * handler, reports the result, and reports a failed try when the handler throws. Get it from {@link
 * Queue#worker(String)}.
 *
 * <p>Three things to know:
 *
 * <ul>
 *   <li>It waits for work only when you set {@link #blockMs(long)}. Without it {@link
 *       #runOnce(QueueHandler)} returns at once when nothing is due.
 *   <li>Each job is held for {@link #leaseMs(long)}, 30 seconds unless you set it, and for as long
 *       as its handler runs. After a crash other workers get it when that time is over.
 *   <li>It takes only jobs without a partition, which is what {@link Queue#enqueue(String, Object)}
 *       makes. For others set {@link #partitionKey(String)}.
 * </ul>
 *
 * <p>The settings do not change a worker: each gives you a new one.
 *
 * <p>A complete worker process. When the connection is lost, a call fails, and the next one
 * connects again:
 *
 * <pre>{@code
 * try (FerricStoreClient connection =
 *                 FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec());
 *         QueueWorkerSession session = new QueueClient(connection)
 *                 .queue("send-email")
 *                 .worker("mailer-1")
 *                 .concurrency(8)
 *                 .blockMs(5_000)
 *                 .openSession(mail -> "sent")) {
 *     while (running()) {
 *         try {
 *             session.runOnce();
 *         } catch (FerricStoreException problem) {
 *             System.err.println("trying again soon: " + problem.getMessage());
 *             Thread.sleep(2_000);
 *         }
 *     }
 * }
 * }</pre>
 */
public final class QueueWorker {
    private final FerricStoreClient client;
    private final String type;
    private final String state;
    private final String worker;
    private final WorkerSettings settings;

    QueueWorker(FerricStoreClient client, String type, String state, String worker) {
        this(client, type, state, worker, WorkerSettings.DEFAULTS);
    }

    private QueueWorker(
            FerricStoreClient client,
            String type,
            String state,
            String worker,
            WorkerSettings settings) {
        this.client = client;
        this.type = type;
        this.state = state;
        this.worker = worker;
        this.settings = settings;
    }

    private QueueWorker with(WorkerSettings next) {
        return new QueueWorker(client, type, state, worker, next);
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
        return with(settings.withBatchSize(batchSize));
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
        return with(settings.withConcurrency(concurrency));
    }

    /**
     * Runs handlers on virtual threads, which is right for many jobs that mostly wait for other
     * systems. It replaces an {@link #executor(ExecutorService)}.
     *
     * @return a new worker with this setting; the one you called stays as it is. Opening a session
     *     throws {@link UnsupportedOperationException} on Java older than 21
     */
    public QueueWorker virtualThreads() {
        return with(settings.withVirtualThreads());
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
        return with(settings.withExecutor(executor));
    }

    /**
     * How long the worker holds a job at first. While the handler runs, the worker renews this each
     * time a third of it has gone, so it need not be as long as the work. A shorter time brings the
     * jobs of a crashed worker back sooner.
     *
     * <pre>{@code
     * QueueWorker encoder = new QueueClient(client).queue("encode-video").worker("encoder-1")
     *         .leaseMs(60_000);
     * }</pre>
     *
     * @param value milliseconds; the default is 30,000
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the number is not positive
     */
    public QueueWorker leaseMs(long value) {
        return with(settings.withLeaseMs(value));
    }

    /**
     * Whether the worker keeps a job for as long as its handler runs. Turn it off when a handler
     * that hangs should lose its job: another worker gets it after {@link #leaseMs(long)}, and what
     * the first one answers then is refused.
     *
     * <pre>{@code
     * QueueWorker caller = new QueueClient(client).queue("call-partner").worker("caller-1")
     *         .leaseMs(120_000)
     *         .leaseRenewal(false);
     * }</pre>
     *
     * @param value {@code true} is the default
     * @return a new worker with this setting; the one you called stays as it is
     */
    public QueueWorker leaseRenewal(boolean value) {
        return with(settings.withRenewLease(value));
    }

    /**
     * How long {@link #runOnce(QueueHandler)} waits for a job when none is ready. The server
     * answers as soon as there is one, so this is quicker than asking again and again, and costs
     * less.
     *
     * <pre>{@code
     * QueueWorker mailer = new QueueClient(client).queue("send-email").worker("mailer-1")
     *         .blockMs(5_000);
     * }</pre>
     *
     * @param value milliseconds; the default 0 does not wait
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the number is negative
     */
    public QueueWorker blockMs(long value) {
        return with(settings.withBlockMs(value));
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
        return with(settings.withPartitionKey(value));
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
        return prefer(settings.preference().withPartitions(partitions));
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
        return prefer(settings.preference().withPartitions(partitions));
    }

    /**
     * Takes jobs waiting in these states first ({@code ferricstore2} 0.2.18+).
     *
     * <pre>{@code
     * QueueWorker painter = new QueueClient(client).queue("paint").worker("gpu-1")
     *         .preferStates(List.of("queued"));
     * }</pre>
     *
     * @param states up to 16 unique non-empty states matching this queue's state; empty for no
     *     state preference
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if any state is invalid, duplicated, {@code running}, {@code
     *     any}, or does not match this queue's state
     */
    public QueueWorker preferStates(List<String> states) {
        List<String> validated = ClaimPreference.requireStates(states);
        ClaimPreference.requireCompatible(List.of(), validated, state, List.of());
        return prefer(settings.preference().withStates(validated));
    }

    /**
     * Takes jobs first from states supplied before each claim ({@code ferricstore2} 0.2.18+).
     *
     * <pre>{@code
     * QueueWorker painter = new QueueClient(client).queue("paint").worker("gpu-1")
     *         .preferStates(() -> List.of("queued"));
     * }</pre>
     *
     * @param states asked before each claim; {@code null} or empty for no state preference
     * @return a new worker with this setting; the one you called stays as it is
     */
    public QueueWorker preferStates(Supplier<List<String>> states) {
        return prefer(settings.preference().withStates(states));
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
        return prefer(settings.preference().withWindowMs(value));
    }

    /**
     * Opts this worker into a heartbeat pool ({@code ferricstore2} 0.2.18+) that assigns preferred
     * partitions across live workers via rendezvous hashing. Cannot be combined with explicit
     * {@link #preferPartitions(List)} or {@link #preferPartitions(Supplier)}.
     *
     * <p>Off by default: workers without {@code workerPool} send zero heartbeat commands. When
     * {@link #partitionKey(String)} is left unset, claims automatically use {@code "ANY"} so
     * pool-assigned partitions can be preferred.
     *
     * <pre>{@code
     * QueueWorker painter = new QueueClient(client).queue("paint").worker("gpu-1")
     *         .partitionKey("ANY")
     *         .workerPool(WorkerPoolOptions.builder("paint", List.of("model-a", "model-b"))
     *                 .ttlMs(30_000)
     *                 .build());
     * }</pre>
     *
     * @param options worker pool options, or {@code null} to disable worker heartbeats
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if explicit {@code preferPartitions} is already set
     */
    public QueueWorker workerPool(WorkerPoolOptions options) {
        return with(settings.withWorkerPool(options));
    }

    /**
     * Registers a callback invoked once when automatic temporary-login self-renewal begins draining
     * this worker because the login reached its maximum lifetime or was revoked or expired.
     *
     * <p>Self-renewal itself requires no configuration: any worker connected with a self-renewable
     * temporary login renews it automatically in the background. Use this callback to stop your
     * poll loop or request fresh credentials when the worker enters drain.
     *
     * <pre>{@code
     * AtomicBoolean stopping = new AtomicBoolean();
     * QueueWorker mailer = new QueueClient(client).queue("send-email").worker("mailer-1")
     *         .onLoginExpiring(event -> {
     *             System.out.println("login expiring for " + event.username() + ": " + event.reason());
     *             stopping.set(true);
     *         });
     * }</pre>
     *
     * @param callback invoked once on drain; {@code null} clears any previous callback
     * @return a new worker with this setting; the one you called stays as it is
     */
    public QueueWorker onLoginExpiring(Consumer<LoginExpiringEvent> callback) {
        return with(settings.withOnLoginExpiring(callback));
    }

    private QueueWorker prefer(ClaimPreference next) {
        return with(settings.withPreference(next));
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
        return settings.openExecutorLease();
    }

    HeldFlows holdFlows() {
        return settings.holdFlows(client);
    }

    FerricStoreClient client() {
        return client;
    }

    Consumer<LoginExpiringEvent> onLoginExpiringCallback() {
        return settings.onLoginExpiring();
    }

    WorkerPoolOptions workerPoolOptions() {
        return settings.workerPool();
    }

    String workerName() {
        return worker;
    }

    QueueWorkerResult runOnce(
            QueueHandler handler,
            WorkerExecutorLease executorLease,
            HeldFlows flows,
            WorkerPoolHeartbeat heartbeat) {
        int claimed = 0;
        int completed = 0;
        int retried = 0;
        int failed = 0;
        int released = 0;
        int concurrency = settings.concurrency();
        long waitMs = settings.blockMs();
        while (claimed < settings.batchSize()) {
            int claimLimit = Math.min(concurrency, settings.batchSize() - claimed);
            List<HeldFlows.Held> jobs =
                    flows.claim(waitMs, blockMs -> claim(claimLimit, blockMs, heartbeat));
            waitMs = 0;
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
            int ready = count(results, JobResult.RELEASED);
            released += ready + count(results, JobResult.RELEASED_FOR_LATER);
            // A job that was put back is ready again: the next claim would bring it at once.
            if (jobs.size() < claimLimit || ready > 0) {
                break;
            }
        }
        return new QueueWorkerResult(claimed, completed, retried, failed, released);
    }

    private List<FlowRecord> claim(int limit, Long blockMs, WorkerPoolHeartbeat heartbeat) {
        ClaimDueOptions.Builder claim =
                settings.claim(type, worker, limit, heartbeat, null).state(state);
        if (blockMs != null) {
            claim.blockMs(blockMs);
        }
        List<FlowRecord> jobs = client.claimDue(claim.build());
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
                        .error(Encoded.error(client.codec(), failure))
                        .build());
        return JobResult.RETRIED;
    }

    private JobResult settle(FlowRecord job, Object result) {
        Outcome outcome =
                Encoded.outcome(
                        client.codec(),
                        result instanceof Outcome typed ? typed : Outcomes.complete(result));
        try {
            return applyOutcome(job, outcome);
        } catch (NativeProtocolException failure) {
            if (Encoded.isUnstorable(failure)) {
                FailOutcome unstorable = Encoded.failUnstorable(client.codec(), failure);
                client.fail(
                        FailOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
                                .partitionKey(job.partitionKey())
                                .error(unstorable.error())
                                .build());
                return JobResult.FAILED;
            }
            throw failure;
        }
    }

    private JobResult applyOutcome(FlowRecord job, Outcome outcome) {
        if (outcome instanceof CompleteOutcome complete) {
            CompleteOptions.Builder options =
                    CompleteOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
                            .partitionKey(job.partitionKey())
                            .result(complete.result())
                            .payload(complete.payload());
            if (complete.ttlMs() != null) {
                options.ttlMs(complete.ttlMs());
            }
            client.complete(options.build());
            return JobResult.COMPLETED;
        }
        if (outcome instanceof RetryOutcome retry) {
            RetryOptions.Builder options =
                    RetryOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
                            .partitionKey(job.partitionKey())
                            .error(retry.error())
                            .payload(retry.payload());
            if (retry.runAtMs() != null) {
                options.runAtMs(retry.runAtMs());
            }
            client.retry(options.build());
            return JobResult.RETRIED;
        }
        if (outcome instanceof FailOutcome fail) {
            FailOptions.Builder options =
                    FailOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
                            .partitionKey(job.partitionKey())
                            .error(fail.error())
                            .payload(fail.payload());
            if (fail.ttlMs() != null) {
                options.ttlMs(fail.ttlMs());
            }
            client.fail(options.build());
            return JobResult.FAILED;
        }
        if (outcome instanceof ReleaseOutcome release) {
            ClaimedItem claim =
                    new ClaimedItem(
                            job.id(), job.leaseToken(), job.fencingToken(), job.partitionKey());
            if (!FlowReleases.release(client, claim, release)) {
                return JobResult.HANDED_BACK;
            }
            return release.runAtMs() == null || release.runAtMs() == 0L
                    ? JobResult.RELEASED
                    : JobResult.RELEASED_FOR_LATER;
        }
        throw new FerricStoreException("Queue handlers cannot return transition outcomes");
    }

    private static int count(List<JobResult> results, JobResult expected) {
        return (int) results.stream().filter(result -> result == expected).count();
    }

    private enum JobResult {
        COMPLETED,
        RETRIED,
        FAILED,
        RELEASED,
        RELEASED_FOR_LATER,
        // The Flow is no longer this worker's; it is not counted.
        HANDED_BACK
    }
}
