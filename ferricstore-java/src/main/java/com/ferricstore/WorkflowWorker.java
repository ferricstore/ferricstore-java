package com.ferricstore;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Takes Flows of a workflow, gives each to the handler of its state, and writes down what the
 * handler decides. Get it from {@link Workflow#worker(String, List)}.
 *
 * <p>Three things to know:
 *
 * <ul>
 *   <li>It waits for work only when you set {@link #blockMs(long)}. Without it {@link #runOnce()}
 *       returns at once when nothing is due.
 *   <li>A Flow is held for {@link #leaseMs(long)}, 30 seconds unless you set it, and for as long as
 *       its handler runs. After a crash other workers get it when that time is over.
 *   <li>It takes only Flows without a partition, which is what {@link Workflow#start(String,
 *       Object)} makes. For others set {@link #partitionKey(String)}.
 * </ul>
 *
 * <p>When a worker dies, its Flow comes to the next worker that claims, whatever state the Flow is
 * in. That worker runs the handler of <em>that</em> state. When it does not work on it, it puts the
 * Flow back, for a worker that does.
 *
 * <p>The settings do not change a worker: each gives you a new one.
 *
 * <p>A complete worker process. When the connection is lost, a call fails, and the next one
 * connects again:
 *
 * <pre>{@code
 * try (FerricStoreClient connection =
 *         FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
 *     Workflow order = new WorkflowClient(connection).workflow("ship-order", "paid");
 *     order.state("paid", ctx -> Outcomes.transition("packed"));
 *     order.state("packed", ctx -> Outcomes.complete("shipped"));
 *     try (WorkflowWorkerSession session =
 *             order.worker("shipper-1", null).concurrency(8).blockMs(5_000).openSession()) {
 *         while (running()) {
 *             try {
 *                 session.runOnce();
 *             } catch (FerricStoreException problem) {
 *                 System.err.println("trying again soon: " + problem.getMessage());
 *                 Thread.sleep(2_000);
 *             }
 *         }
 *     }
 * }
 * }</pre>
 */
public final class WorkflowWorker {
    private final FerricStoreClient client;
    private final String type;
    private final String worker;
    private final List<String> states;
    private final Map<String, WorkflowHandler> handlers;
    private final Map<String, AsyncWorkflowHandler> asyncHandlers;
    private final WorkerSettings settings;

    WorkflowWorker(
            FerricStoreClient client,
            String type,
            String worker,
            List<String> states,
            Map<String, WorkflowHandler> handlers,
            Map<String, AsyncWorkflowHandler> asyncHandlers) {
        this(client, type, worker, states, handlers, asyncHandlers, WorkerSettings.DEFAULTS);
    }

    private WorkflowWorker(
            FerricStoreClient client,
            String type,
            String worker,
            List<String> states,
            Map<String, WorkflowHandler> handlers,
            Map<String, AsyncWorkflowHandler> asyncHandlers,
            WorkerSettings settings) {
        this.client = client;
        this.type = type;
        this.worker = worker;
        this.states = states;
        this.handlers = handlers;
        this.asyncHandlers = asyncHandlers;
        this.settings = settings;
    }

    private WorkflowWorker with(WorkerSettings next) {
        return new WorkflowWorker(client, type, worker, states, handlers, asyncHandlers, next);
    }

    /**
     * How many Flows of each state one {@link #runOnce()} handles at most. It claims only as many
     * at a time as it can start at once.
     *
     * <p>A cron job that ships at most 500 orders each time it runs:
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * int shipped = order.worker("shipper-1", null).concurrency(20).batchSize(500).runOnce();
     * }</pre>
     *
     * @param batchSize 1 or more; the default is 100
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the number is not positive
     */
    public WorkflowWorker batchSize(int batchSize) {
        return with(settings.withBatchSize(batchSize));
    }

    /**
     * How many Flows run at the same time, each on a thread of its own. The next ones are claimed
     * when all of them have ended.
     *
     * <p>The carrier allows 16 connections, so call it for 16 orders at a time:
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorker shipper = order.worker("shipper-1", null).concurrency(16);
     * }</pre>
     *
     * @param concurrency 1 or more; the default is 1
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the number is not positive
     */
    public WorkflowWorker concurrency(int concurrency) {
        return with(settings.withConcurrency(concurrency));
    }

    /**
     * Runs handlers on virtual threads, which is right for many Flows that mostly wait for other
     * systems. It replaces an {@link #executor(ExecutorService)}.
     *
     * @return a new worker with this setting; the one you called stays as it is. Opening a session
     *     throws {@link UnsupportedOperationException} on Java older than 21
     */
    public WorkflowWorker virtualThreads() {
        return with(settings.withVirtualThreads());
    }

    /**
     * Runs handlers on a pool of yours. The worker does not close it.
     *
     * <p>Share a pool with the rest of the program:
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * ExecutorService pool = Executors.newFixedThreadPool(8);
     * order.worker("shipper-1", null).concurrency(8).executor(pool).runOnce();
     * pool.shutdown();
     * }</pre>
     *
     * @param executor the pool; it must hand the work to another thread and not run it in the
     *     calling one
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the pool is {@code null}
     */
    public WorkflowWorker executor(ExecutorService executor) {
        return with(settings.withExecutor(executor));
    }

    /**
     * How long the worker holds a Flow at first, and what a step renews it to. While the handler
     * runs, the worker renews this each time a third of it has gone, so it need not be as long as
     * the work. A shorter time brings the Flows of a crashed worker back sooner.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorker shipper = order.worker("shipper-1", null).leaseMs(60_000);
     * }</pre>
     *
     * @param value milliseconds; the default is 30,000
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the number is not positive
     */
    public WorkflowWorker leaseMs(long value) {
        return with(settings.withLeaseMs(value));
    }

    /**
     * Whether the worker keeps a Flow for as long as its handler runs. Turn it off when a handler
     * that hangs should lose its Flow: another worker gets it after {@link #leaseMs(long)}, and
     * what the first one answers then is refused.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorker shipper = order.worker("shipper-1", null).leaseMs(120_000).leaseRenewal(false);
     * }</pre>
     *
     * @param value {@code true} is the default
     * @return a new worker with this setting; the one you called stays as it is
     */
    public WorkflowWorker leaseRenewal(boolean value) {
        return with(settings.withRenewLease(value));
    }

    /**
     * How long {@link #runOnce()} waits for a Flow when none is ready in any of its states. The
     * server answers as soon as there is one, so this is quicker than asking again and again, and
     * costs less. {@link #runOnceAsync(Executor)} does not wait.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorker shipper = order.worker("shipper-1", null).blockMs(5_000);
     * }</pre>
     *
     * @param value milliseconds; the default 0 does not wait
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the number is negative
     */
    public WorkflowWorker blockMs(long value) {
        return with(settings.withBlockMs(value));
    }

    /**
     * Whether to take over Flows whose worker has gone away. When no worker does, they stay stuck.
     *
     * <p>Keep one worker for fresh orders only, while others clean up after crashes:
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorker express = order.worker("express-1", null).reclaimExpired(false);
     * WorkflowWorker regular = order.worker("shipper-1", null);
     * }</pre>
     *
     * @param value {@code false} to take only fresh Flows; the default is {@code true}
     * @return a new worker with this setting; the one you called stays as it is
     */
    public WorkflowWorker reclaimExpired(boolean value) {
        return with(settings.withReclaimExpired(value));
    }

    /**
     * Takes Flows only from one partition. Without it the worker sees only Flows that were created
     * without a partition.
     *
     * <p>One worker for all customers, and one that only the largest customer gets:
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorker everybody = order.worker("shipper-1", null).partitionKey("ANY");
     * WorkflowWorker reserved = order.worker("shipper-2", null).partitionKey("customer-7");
     * }</pre>
     *
     * @param value the partition key; {@code "ANY"} takes Flows from all partitions
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the key is blank
     */
    public WorkflowWorker partitionKey(String value) {
        return with(settings.withPartitionKey(value));
    }

    /**
     * Takes Flows from these partitions first and from the others when those have nothing due. Use
     * it when changing costs time, such as a GPU that has one model loaded. Needs ferricstore2
     * 0.2.12 or newer.
     *
     * <pre>{@code
     * Workflow image = new WorkflowClient(client).workflow("paint", "queued");
     * image.state("queued", ctx -> Outcomes.complete("painted"));
     * WorkflowWorker painter = image.worker("gpu-1", null)
     *         .partitionKey("ANY")
     *         .preferPartitions(List.of("model-large"));
     * }</pre>
     *
     * @param partitions up to 16 partitions, the best first, all of them within {@link
     *     #partitionKey(String)}; empty for no preference
     * @return a new worker with this setting; the one you called stays as it is
     */
    public WorkflowWorker preferPartitions(List<String> partitions) {
        return prefer(settings.preference().withPartitions(partitions));
    }

    /**
     * Takes Flows first from partitions that change while the worker runs, such as those of the
     * model that is loaded now. Needs ferricstore2 0.2.12 or newer.
     *
     * <pre>{@code
     * String[] loaded = {"model-small"};
     * Workflow image = new WorkflowClient(client).workflow("paint", "queued");
     * image.state("queued", ctx -> Outcomes.complete("painted"));
     * WorkflowWorker painter = image.worker("gpu-1", null)
     *         .partitionKey("ANY")
     *         .preferPartitions(() -> List.of(loaded[0]));
     * }</pre>
     *
     * @param partitions asked before each claim; {@code null} or an empty list means no preference
     *     this time
     * @return a new worker with this setting; the one you called stays as it is
     */
    public WorkflowWorker preferPartitions(Supplier<List<String>> partitions) {
        return prefer(settings.preference().withPartitions(partitions));
    }

    /**
     * Takes Flows waiting in these states first and from the worker's other states when those have
     * nothing due ({@code ferricstore2} 0.2.18+). When non-empty, each poll claims across all of
     * this worker's states together so the server ranks them in preference order.
     *
     * <pre>{@code
     * Workflow page = new WorkflowClient(client).workflow("page", "draw");
     * page.state("draw", ctx -> Outcomes.transition("letter"));
     * page.state("letter", ctx -> Outcomes.complete("done"));
     * WorkflowWorker artist = page.worker("artist-1", List.of("letter", "draw"))
     *         .preferStates(List.of("draw"));
     * }</pre>
     *
     * @param preferredStates up to 16 unique non-empty states covered by this worker; empty for no
     *     state preference
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if any state is invalid, duplicated, {@code running}, {@code
     *     any}, or not in this worker's states
     */
    public WorkflowWorker preferStates(List<String> preferredStates) {
        List<String> validated = ClaimPreference.requireStates(preferredStates);
        if (!validated.isEmpty() && !states.isEmpty()) {
            ClaimPreference.requireCompatible(List.of(), validated, null, states);
        }
        return prefer(settings.preference().withStates(validated));
    }

    /**
     * Takes Flows first from states supplied before each claim ({@code ferricstore2} 0.2.18+).
     *
     * <pre>{@code
     * Workflow page = new WorkflowClient(client).workflow("page", "draw");
     * page.state("draw", ctx -> Outcomes.transition("letter"));
     * page.state("letter", ctx -> Outcomes.complete("done"));
     * WorkflowWorker artist = page.worker("artist-1", List.of("letter", "draw"))
     *         .preferStates(() -> List.of("draw"));
     * }</pre>
     *
     * @param preferredStates asked before each claim; {@code null} or empty for no state preference
     * @return a new worker with this setting; the one you called stays as it is
     */
    public WorkflowWorker preferStates(Supplier<List<String>> preferredStates) {
        return prefer(settings.preference().withStates(preferredStates));
    }

    /**
     * Limits the preference, so other Flows do not wait for ever: a Flow is not passed over for a
     * preferred one that became due this much later.
     *
     * <p>Prefer the model that is loaded, but let nobody wait ten seconds longer for it:
     *
     * <pre>{@code
     * Workflow answer = new WorkflowClient(client).workflow("answer-question", "asked");
     * answer.state("asked", ctx -> Outcomes.complete("42"));
     * WorkflowWorker gpu = answer.worker("gpu-1", null)
     *         .partitionKey("ANY")
     *         .preferPartitions(List.of("model:llama"))
     *         .preferWindowMs(10_000);
     * }</pre>
     *
     * @param value milliseconds; the server's default is 60,000
     * @return a new worker with this setting; the one you called stays as it is
     */
    public WorkflowWorker preferWindowMs(long value) {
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
     * Workflow page = new WorkflowClient(client).workflow("page", "draw");
     * page.state("draw", ctx -> Outcomes.complete("drawn"));
     * WorkflowWorker artist = page.worker("gpu-1", null)
     *         .partitionKey("ANY")
     *         .workerPool(WorkerPoolOptions.builder("page", List.of("book-1", "book-2"))
     *                 .ttlMs(30_000)
     *                 .build());
     * }</pre>
     *
     * @param options worker pool options, or {@code null} to disable worker heartbeats
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if explicit {@code preferPartitions} is already set
     */
    public WorkflowWorker workerPool(WorkerPoolOptions options) {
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
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorker shipper = order.worker("shipper-1", null)
     *         .onLoginExpiring(event -> stopping.set(true));
     * }</pre>
     *
     * @param callback invoked once on drain; {@code null} clears any previous callback
     * @return a new worker with this setting; the one you called stays as it is
     */
    public WorkflowWorker onLoginExpiring(Consumer<LoginExpiringEvent> callback) {
        return with(settings.withOnLoginExpiring(callback));
    }

    private WorkflowWorker prefer(ClaimPreference next) {
        return with(settings.withPreference(next));
    }

    /**
     * Goes through the states once, handles the Flows that are ready, and returns: for a test or a
     * script. A worker that runs for long opens a session, which keeps its threads.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * int handled = order.worker("shipper-1", null).runOnce();
     * }</pre>
     *
     * @return how many Flows were handled; 0 when nothing was due
     * @throws StaleLeaseException if a step took longer than the lease and another worker has the
     *     Flow. The other Flows of the round were handled
     * @throws DurableMutationOutcomeUnknownException if the connection broke while a step was on
     *     its way
     * @throws FerricStoreException if the server could not be asked, a state has no handler, or a
     *     handler was interrupted
     */
    public int runOnce() {
        try (WorkflowWorkerSession session = openSession()) {
            return session.runOnce();
        }
    }

    /**
     * Goes through the states once without blocking a thread. Use it with handlers from {@link
     * Workflow#stateAsync(String, AsyncWorkflowHandler)}.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.stateAsync("paid", ctx -> CompletableFuture.completedFuture(Outcomes.complete("shipped")));
     * ExecutorService pool = Executors.newFixedThreadPool(4);
     * int handled = order.worker("shipper-1", null).runOnceAsync(pool).join();
     * pool.shutdown();
     * }</pre>
     *
     * @param executor where handlers start. It must hand the work to another thread; one that runs
     *     it in the calling thread is refused. It is not closed
     * @return a future with how many Flows were handled. It fails with the exceptions that {@link
     *     #runOnce()} throws
     * @throws IllegalArgumentException if the executor is {@code null} or runs work in the calling
     *     thread
     */
    @SuppressWarnings("PMD.UseTryWithResources")
    public CompletableFuture<Integer> runOnceAsync(Executor executor) {
        if (executor == null) {
            throw new IllegalArgumentException("executor cannot be null");
        }
        requireDispatchingExecutor(executor);
        WorkerPoolHeartbeat heartbeat =
                settings.workerPool() == null
                        ? null
                        : WorkerPoolHeartbeat.start(client, settings.workerPool(), worker, null);
        LoginRenewal loginRenewal = null;
        boolean attached = false;
        try {
            AtomicBoolean draining = new AtomicBoolean();
            loginRenewal =
                    LoginRenewal.start(
                            client, settings.onLoginExpiring(), reason -> draining.set(true));
            CompletableFuture<Integer> result;
            if (settings.preference().explicitStates() && !states.isEmpty()) {
                String missing = firstUnhandledState();
                if (missing != null) {
                    return CompletableFuture.failedFuture(
                            new FerricStoreException("no workflow handler for state " + missing));
                }
                result = runPreferredStatesAsync(0, 0, executor, draining, loginRenewal, heartbeat);
            } else {
                result = runStatesAsync(0, 0, executor, draining, loginRenewal, heartbeat);
            }
            LoginRenewal activeLoginRenewal = loginRenewal;
            result.whenComplete(
                    (ignored, failure) -> {
                        if (heartbeat != null) {
                            heartbeat.close();
                        }
                        activeLoginRenewal.close();
                    });
            attached = true;
            return result;
        } finally {
            if (!attached) {
                if (heartbeat != null) {
                    heartbeat.close();
                }
                if (loginRenewal != null) {
                    loginRenewal.close();
                }
            }
        }
    }

    private String firstUnhandledState() {
        for (String state : states) {
            if (!handles(state)) {
                return state;
            }
        }
        return null;
    }

    private static void requireDispatchingExecutor(Executor executor) {
        Thread caller = Thread.currentThread();
        AtomicBoolean inline = new AtomicBoolean();
        executor.execute(
                () -> {
                    if (Thread.currentThread().equals(caller)) {
                        inline.set(true);
                    }
                });
        if (inline.get()) {
            throw new IllegalArgumentException(
                    "workflow executor must dispatch asynchronously; inline executors can deadlock transport callbacks");
        }
    }

    /**
     * Opens a worker that runs until you close it.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * try (WorkflowWorkerSession session = order.worker("shipper-1", null).openSession()) {
     *     session.runOnce();
     * }
     * }</pre>
     *
     * @return the session; close or drain it when you stop
     * @throws UnsupportedOperationException if {@link #virtualThreads()} is set on Java older than
     *     21
     */
    public WorkflowWorkerSession openSession() {
        return new WorkflowWorkerSession(this);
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

    int runOnce(WorkerExecutorLease executorLease, HeldFlows flows, WorkerPoolHeartbeat heartbeat) {
        Round round = new Round();
        if (settings.preference().explicitStates() && !states.isEmpty()) {
            for (String state : states) {
                requireHandler(state);
            }
            runAllStatesPreferred(executorLease, flows, heartbeat, round);
            return round.applied;
        }
        for (String state : states) {
            requireHandler(state);
            runState(state, executorLease, flows, heartbeat, round);
        }
        if (round.claimed == 0 && settings.blockMs() > 0 && !states.isEmpty()) {
            waitForWork(executorLease, flows, heartbeat, round);
        }
        return round.applied;
    }

    private void runAllStatesPreferred(
            WorkerExecutorLease executorLease,
            HeldFlows flows,
            WorkerPoolHeartbeat heartbeat,
            Round round) {
        int claimed = 0;
        long waitMs = settings.blockMs();
        String asked = states.size() == 1 ? states.get(0) : null;
        while (claimed < settings.batchSize()) {
            int claimLimit = Math.min(settings.concurrency(), settings.batchSize() - claimed);
            List<HeldFlows.Held> jobs =
                    flows.claim(waitMs, blockMs -> claim(states, claimLimit, blockMs, heartbeat));
            waitMs = 0;
            if (jobs.isEmpty()) {
                return;
            }
            boolean putBack = run(jobs, asked, executorLease, round);
            claimed += jobs.size();
            if (jobs.size() < claimLimit || putBack) {
                return;
            }
        }
    }

    private void requireHandler(String state) {
        if (!handles(state)) {
            throw new FerricStoreException("no workflow handler for state " + state);
        }
    }

    private void runState(
            String state,
            WorkerExecutorLease executorLease,
            HeldFlows flows,
            WorkerPoolHeartbeat heartbeat,
            Round round) {
        int claimed = 0;
        while (claimed < settings.batchSize()) {
            int claimLimit = Math.min(settings.concurrency(), settings.batchSize() - claimed);
            List<HeldFlows.Held> jobs =
                    flows.claim(() -> claim(List.of(state), claimLimit, null, heartbeat));
            boolean putBack = run(jobs, state, executorLease, round);
            claimed += jobs.size();
            // A Flow that was put back is ready again: the next claim would bring it at once.
            if (jobs.size() < claimLimit || putBack) {
                return;
            }
        }
    }

    /** Nothing was ready in any state, so one claim waits for all of them together. */
    private void waitForWork(
            WorkerExecutorLease executorLease,
            HeldFlows flows,
            WorkerPoolHeartbeat heartbeat,
            Round round) {
        int claimLimit = Math.min(settings.concurrency(), settings.batchSize());
        List<HeldFlows.Held> jobs =
                flows.claim(
                        settings.blockMs(),
                        blockMs -> claim(states, claimLimit, blockMs, heartbeat));
        run(jobs, states.size() == 1 ? states.get(0) : null, executorLease, round);
    }

    /** Handles these Flows and says whether a handler put one back. */
    private boolean run(
            List<HeldFlows.Held> jobs, String asked, WorkerExecutorLease lease, Round round) {
        List<Settled> results =
                WorkerExecutors.run(
                        jobs,
                        settings.concurrency(),
                        lease,
                        job -> apply(job, handlerFor(job.job(), asked)));
        round.claimed += jobs.size();
        round.applied +=
                (int)
                        results.stream()
                                .filter(it -> it == Settled.APPLIED || it == Settled.PUT_BACK)
                                .count();
        return results.contains(Settled.PUT_BACK);
    }

    private boolean handles(String state) {
        return handlers.containsKey(state) || asyncHandlers.containsKey(state);
    }

    /**
     * The handler of the state that {@code job} is in. A claim for one state also brings Flows
     * whose lease ran out in any other, so the state that was asked for does not say what to do.
     * When this worker does not work on that state, the Flow goes back there. That is a transition,
     * as servers before ferricstore2 0.2.11 cannot release.
     */
    private StateHandler handlerFor(FlowRecord job, String asked) {
        String state = job.runState();
        if (state == null || state.isEmpty() || "running".equals(asked)) {
            state = asked;
        }
        if (state == null) {
            throw new FerricStoreException(
                    "the server did not say in which state " + job.id() + " is");
        }
        if (states.contains(state) && handles(state)) {
            return new StateHandler(state, handlers.get(state), asyncHandlers.get(state), false);
        }
        String back = state;
        return new StateHandler(back, context -> Outcomes.transition(back), null, true);
    }

    private List<FlowRecord> claim(
            List<String> wanted, int limit, Long blockMs, WorkerPoolHeartbeat heartbeat) {
        List<FlowRecord> jobs = client.claimDue(claimOptions(wanted, limit, blockMs, heartbeat));
        requireClaimLimit(jobs, limit);
        return jobs;
    }

    private ClaimDueOptions claimOptions(
            List<String> wanted, int limit, Long blockMs, WorkerPoolHeartbeat heartbeat) {
        ClaimDueOptions.Builder claim = settings.claim(type, worker, limit, heartbeat, null);
        if (wanted.size() == 1) {
            claim.state(wanted.get(0));
        } else {
            claim.states(wanted);
        }
        if (blockMs != null) {
            claim.blockMs(blockMs);
        }
        return claim.build();
    }

    private CompletableFuture<Integer> runPreferredStatesAsync(
            int applied,
            int claimedSoFar,
            Executor handlerExecutor,
            AtomicBoolean draining,
            LoginRenewal loginRenewal,
            WorkerPoolHeartbeat heartbeat) {
        if (draining.get() || claimedSoFar >= settings.batchSize()) {
            return CompletableFuture.completedFuture(applied);
        }
        int claimLimit = Math.min(settings.concurrency(), settings.batchSize() - claimedSoFar);
        CompletableFuture<List<FlowRecord>> claimed;
        try {
            claimed =
                    client.claimDueAsyncForWorker(
                            claimOptions(states, claimLimit, null, heartbeat));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        String asked = states.size() == 1 ? states.get(0) : null;
        return AsyncFutures.compose(
                claimed,
                jobs -> {
                    requireClaimLimit(jobs, claimLimit);
                    if (jobs.isEmpty()) {
                        return CompletableFuture.completedFuture(applied);
                    }
                    for (FlowRecord job : jobs) {
                        Long leaseDeadlineMs = job.leaseDeadlineMs();
                        if (leaseDeadlineMs != null) {
                            loginRenewal.calibrateFromLease(leaseDeadlineMs, settings.leaseMs());
                            break;
                        }
                    }
                    AtomicBoolean putBack = new AtomicBoolean();
                    return AsyncFutures.compose(
                            runJobsAsync(jobs, 0, 0, asked, handlerExecutor, putBack),
                            handled -> {
                                int totalClaimed = claimedSoFar + jobs.size();
                                int totalApplied = applied + handled;
                                if (draining.get()
                                        || jobs.size() < claimLimit
                                        || totalClaimed >= settings.batchSize()
                                        || putBack.get()) {
                                    return CompletableFuture.completedFuture(totalApplied);
                                }
                                return runPreferredStatesAsync(
                                        totalApplied,
                                        totalClaimed,
                                        handlerExecutor,
                                        draining,
                                        loginRenewal,
                                        heartbeat);
                            });
                });
    }

    private CompletableFuture<Integer> runStatesAsync(
            int stateIndex,
            int applied,
            Executor handlerExecutor,
            AtomicBoolean draining,
            LoginRenewal loginRenewal,
            WorkerPoolHeartbeat heartbeat) {
        if (draining.get() || stateIndex == states.size()) {
            return CompletableFuture.completedFuture(applied);
        }
        String state = states.get(stateIndex);
        if (!handles(state)) {
            return CompletableFuture.failedFuture(
                    new FerricStoreException("no workflow handler for state " + state));
        }
        return runStateBatchesAsync(
                stateIndex, applied, 0, state, handlerExecutor, draining, loginRenewal, heartbeat);
    }

    private CompletableFuture<Integer> runStateBatchesAsync(
            int stateIndex,
            int applied,
            int claimedForState,
            String state,
            Executor handlerExecutor,
            AtomicBoolean draining,
            LoginRenewal loginRenewal,
            WorkerPoolHeartbeat heartbeat) {
        if (draining.get()) {
            return CompletableFuture.completedFuture(applied);
        }
        if (claimedForState >= settings.batchSize()) {
            return runStatesAsync(
                    stateIndex + 1, applied, handlerExecutor, draining, loginRenewal, heartbeat);
        }
        int claimLimit = Math.min(settings.concurrency(), settings.batchSize() - claimedForState);
        CompletableFuture<List<FlowRecord>> claimed;
        try {
            claimed =
                    client.claimDueAsyncForWorker(
                            claimOptions(List.of(state), claimLimit, null, heartbeat));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return AsyncFutures.compose(
                claimed,
                jobs ->
                        continueStateBatchAsync(
                                jobs,
                                claimLimit,
                                stateIndex,
                                applied,
                                claimedForState,
                                state,
                                handlerExecutor,
                                draining,
                                loginRenewal,
                                heartbeat));
    }

    private CompletableFuture<Integer> continueStateBatchAsync(
            List<FlowRecord> jobs,
            int claimLimit,
            int stateIndex,
            int applied,
            int claimedForState,
            String state,
            Executor handlerExecutor,
            AtomicBoolean draining,
            LoginRenewal loginRenewal,
            WorkerPoolHeartbeat heartbeat) {
        requireClaimLimit(jobs, claimLimit);
        if (jobs.isEmpty()) {
            return runStatesAsync(
                    stateIndex + 1, applied, handlerExecutor, draining, loginRenewal, heartbeat);
        }
        for (FlowRecord job : jobs) {
            Long leaseDeadlineMs = job.leaseDeadlineMs();
            if (leaseDeadlineMs != null) {
                loginRenewal.calibrateFromLease(leaseDeadlineMs, settings.leaseMs());
                break;
            }
        }
        AtomicBoolean putBack = new AtomicBoolean();
        return AsyncFutures.compose(
                runJobsAsync(jobs, 0, 0, state, handlerExecutor, putBack),
                handled -> {
                    int totalClaimedForState = claimedForState + jobs.size();
                    int totalApplied = applied + handled;
                    if (draining.get()) {
                        return CompletableFuture.completedFuture(totalApplied);
                    }
                    if (jobs.size() < claimLimit
                            || totalClaimedForState >= settings.batchSize()
                            || putBack.get()) {
                        return runStatesAsync(
                                stateIndex + 1,
                                totalApplied,
                                handlerExecutor,
                                draining,
                                loginRenewal,
                                heartbeat);
                    }
                    return runStateBatchesAsync(
                            stateIndex,
                            totalApplied,
                            totalClaimedForState,
                            state,
                            handlerExecutor,
                            draining,
                            loginRenewal,
                            heartbeat);
                });
    }

    private static void requireClaimLimit(List<FlowRecord> jobs, int claimLimit) {
        if (jobs.size() > claimLimit) {
            throw new FerricStoreException("FLOW.CLAIM_DUE returned more jobs than requested");
        }
    }

    private CompletableFuture<Integer> runJobsAsync(
            List<FlowRecord> jobs,
            int offset,
            int applied,
            String state,
            Executor handlerExecutor,
            AtomicBoolean putBack) {
        if (offset >= jobs.size()) {
            return CompletableFuture.completedFuture(applied);
        }
        int end = Math.min(jobs.size(), offset + settings.concurrency());
        List<CompletableFuture<Boolean>> wave =
                jobs.subList(offset, end).stream()
                        .map(
                                job ->
                                        applyAsync(
                                                job,
                                                handlerFor(job, state),
                                                handlerExecutor,
                                                putBack))
                        .toList();
        return AsyncFutures.compose(
                AsyncFutures.sequence(wave),
                outcomes -> {
                    int waveApplied = (int) outcomes.stream().filter(Boolean::booleanValue).count();
                    return runJobsAsync(
                            jobs, end, applied + waveApplied, state, handlerExecutor, putBack);
                });
    }

    private CompletableFuture<Boolean> applyAsync(
            FlowRecord job, StateHandler own, Executor handlerExecutor, AtomicBoolean putBack) {
        AtomicReference<LeaseRenewal> renewalRef = new AtomicReference<>();
        WorkflowContext context =
                new WorkflowContext(
                        client,
                        job,
                        own.state(),
                        DurableStepOptions.builder().leaseMs(settings.leaseMs()).build(),
                        handlerExecutor,
                        newLeaseMs -> {
                            LeaseRenewal current = renewalRef.get();
                            if (current != null) {
                                current.updateLeaseMs(newLeaseMs);
                            }
                        });
        LeaseRenewal renewal =
                settings.renewLease()
                        ? LeaseRenewal.start(client, settings.leaseMs(), context::heldClaim)
                        : null;
        renewalRef.set(renewal);
        CompletableFuture<Outcome> handled =
                invokeHandlerAsync(context, own.handler(), own.asyncHandler(), handlerExecutor);
        CompletableFuture<Boolean> result = new CompletableFuture<>();
        AtomicReference<CompletableFuture<?>> active = new AtomicReference<>(handled);
        handled.whenComplete(
                (returned, handlerFailure) -> {
                    if (renewal != null) {
                        renewal.close();
                    }
                    if (result.isDone()) {
                        return;
                    }
                    try {
                        if (handlerFailure != null) {
                            Throwable failure = AsyncFutures.unwrap(handlerFailure);
                            rethrowNonRetryable(failure, job.id(), false);
                            ClaimedItem current = context.claimForFinalization();
                            CompletableFuture<Object> retry =
                                    client.retryAsyncForWorker(
                                            RetryOptions.builder(
                                                            current.id(),
                                                            current.leaseToken(),
                                                            current.fencingToken())
                                                    .partitionKey(current.partitionKey())
                                                    .error(Encoded.error(client.codec(), failure))
                                                    .build());
                            active.set(retry);
                            if (result.isCancelled()) {
                                retry.cancel(false);
                                return;
                            }
                            completeBoolean(retry, result, !own.bounced());
                            return;
                        }
                        Outcome outcome = Encoded.outcome(client.codec(), returned);
                        if (putsBack(outcome)) {
                            putBack.set(true);
                        }
                        ClaimedItem current = context.claimForFinalization();
                        CompletableFuture<Object> mutation =
                                settleOutcomeAsync(current, outcome, result, active);
                        if (result.isCancelled()) {
                            mutation.cancel(false);
                            return;
                        }
                        completeBoolean(mutation, result, !own.bounced());
                    } catch (RuntimeException | Error terminal) {
                        result.completeExceptionally(terminal);
                    }
                });
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        if (renewal != null) {
                            renewal.close();
                        }
                        active.get().cancel(false);
                    }
                });
        return result;
    }

    private CompletableFuture<Outcome> invokeHandlerAsync(
            WorkflowContext context,
            WorkflowHandler handler,
            AsyncWorkflowHandler asyncHandler,
            Executor handlerExecutor) {
        CompletableFuture<Outcome> result = new CompletableFuture<>();
        AtomicReference<CompletableFuture<?>> active = new AtomicReference<>();
        Thread submittingThread = Thread.currentThread();
        AtomicBoolean dispatchReturned = new AtomicBoolean();
        try {
            handlerExecutor.execute(
                    () -> {
                        if (result.isDone()) {
                            return;
                        }
                        if (!dispatchReturned.get()
                                && Thread.currentThread().equals(submittingThread)) {
                            result.completeExceptionally(
                                    new FerricStoreException(
                                            "workflow executor ran a handler inline; no user code was executed"));
                            return;
                        }
                        try {
                            CompletionStage<Outcome> handled =
                                    handler != null
                                            ? CompletableFuture.completedFuture(
                                                    handler.handle(context))
                                            : asyncHandler.handle(context);
                            CompletableFuture<Outcome> userStage = stage(handled);
                            active.set(userStage);
                            if (result.isCancelled()) {
                                userStage.cancel(false);
                                return;
                            }
                            userStage.whenComplete(
                                    (outcome, failure) -> {
                                        if (failure == null) {
                                            result.complete(outcome);
                                        } else {
                                            result.completeExceptionally(
                                                    AsyncFutures.unwrap(failure));
                                        }
                                    });
                        } catch (Exception | Error failure) {
                            result.completeExceptionally(failure);
                        }
                    });
        } catch (RuntimeException failure) {
            result.completeExceptionally(failure);
        } finally {
            dispatchReturned.set(true);
        }
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        context.cancelActiveMutation();
                        CompletableFuture<?> current = active.get();
                        if (current != null) {
                            current.cancel(false);
                        }
                    }
                });
        return result;
    }

    private CompletableFuture<Object> settleOutcomeAsync(
            ClaimedItem current,
            Outcome outcome,
            CompletableFuture<Boolean> result,
            AtomicReference<CompletableFuture<?>> active) {
        CompletableFuture<Object> mutation;
        try {
            mutation = applyOutcomeAsync(current, outcome);
        } catch (NativeProtocolException failure) {
            if (Encoded.isUnstorable(failure)) {
                CompletableFuture<Object> fallback =
                        client.failAsyncForWorker(
                                failOptions(
                                        current, Encoded.failUnstorable(client.codec(), failure)));
                active.set(fallback);
                return fallback;
            }
            throw failure;
        }
        active.set(mutation);
        return mutation.exceptionallyCompose(
                failure -> {
                    if (result.isCancelled() || !Encoded.isUnstorable(failure)) {
                        return AsyncFutures.failed(failure);
                    }
                    CompletableFuture<Object> fallback =
                            client.failAsyncForWorker(
                                    failOptions(
                                            current,
                                            Encoded.failUnstorable(client.codec(), failure)));
                    active.set(fallback);
                    if (result.isCancelled()) {
                        fallback.cancel(false);
                    }
                    return fallback;
                });
    }

    private CompletableFuture<Object> applyOutcomeAsync(ClaimedItem current, Outcome outcome) {
        if (outcome instanceof TransitionOutcome transition) {
            return client.transitionAsyncForWorker(
                    applyTransitionOutcome(
                                    TransitionOptions.builder(
                                            current.id(),
                                            current.state(),
                                            transition.toState(),
                                            current.leaseToken(),
                                            current.fencingToken()),
                                    transition)
                            .partitionKey(current.partitionKey())
                            .build());
        }
        if (outcome instanceof CompleteOutcome complete) {
            return client.completeAsyncForWorker(completeOptions(current, complete));
        }
        if (outcome instanceof RetryOutcome retry) {
            return client.retryAsyncForWorker(
                    applyRetryOutcome(
                                    RetryOptions.builder(
                                            current.id(),
                                            current.leaseToken(),
                                            current.fencingToken()),
                                    retry)
                            .partitionKey(current.partitionKey())
                            .error(retry.error())
                            .payload(retry.payload())
                            .build());
        }
        if (outcome instanceof ReleaseOutcome release) {
            return FlowReleases.releaseAsync(client, current, release);
        }
        if (outcome instanceof WaitForChildrenOutcome wait) {
            return client.spawnChildrenAsyncForWorker(wait.spawnOptions(current));
        }
        if (outcome instanceof FailOutcome fail) {
            return client.failAsyncForWorker(failOptions(current, fail));
        }
        return CompletableFuture.completedFuture(null);
    }

    private static void completeBoolean(
            CompletableFuture<?> source, CompletableFuture<Boolean> destination, boolean applied) {
        source.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) {
                        destination.complete(applied);
                    } else {
                        destination.completeExceptionally(AsyncFutures.unwrap(failure));
                    }
                });
    }

    private static <T> CompletableFuture<T> stage(CompletionStage<T> stage) {
        if (stage == null) {
            return CompletableFuture.failedFuture(
                    new FerricStoreException("asynchronous workflow handler returned null"));
        }
        return stage.toCompletableFuture();
    }

    /** Runs the handler and settles its Flow; {@code false} when a drain took the Flow. */
    private Settled apply(HeldFlows.Held flow, StateHandler own) {
        WorkflowContext context =
                new WorkflowContext(
                        client,
                        flow.job(),
                        own.state(),
                        DurableStepOptions.builder().leaseMs(settings.leaseMs()).build(),
                        java.util.concurrent.ForkJoinPool.commonPool(),
                        flow::updateLeaseMs);
        if (!flow.start(context::heldClaim)) {
            return Settled.HANDED_BACK;
        }
        try {
            return handle(flow, context, own);
        } finally {
            flow.leave();
        }
    }

    private Settled handle(HeldFlows.Held flow, WorkflowContext context, StateHandler own) {
        Outcome outcome;
        try {
            outcome =
                    own.handler() != null
                            ? own.handler().handle(context)
                            : AsyncFutures.await(
                                    stage(own.asyncHandler().handle(context)),
                                    "asynchronous workflow handler was interrupted");
        } catch (Exception failure) {
            if (isCancellationOrInterruption(failure) || Thread.currentThread().isInterrupted()) {
                context.cancelActiveMutation();
            }
            if (!flow.finish()) {
                context.cancelActiveMutation();
                return Settled.HANDED_BACK;
            }
            rethrowNonRetryable(failure, flow.job().id(), true);
            ClaimedItem current = context.claimForFinalization();
            client.retry(
                    RetryOptions.builder(current.id(), current.leaseToken(), current.fencingToken())
                            .partitionKey(current.partitionKey())
                            .error(Encoded.error(client.codec(), failure))
                            .build());
            return Settled.APPLIED;
        }
        if (!flow.finish()) {
            context.cancelActiveMutation();
            return Settled.HANDED_BACK;
        }
        Outcome stored = Encoded.outcome(client.codec(), outcome);
        ClaimedItem current = context.claimForFinalization();
        try {
            settle(current, stored);
        } catch (NativeProtocolException failure) {
            if (Encoded.isUnstorable(failure)) {
                client.fail(failOptions(current, Encoded.failUnstorable(client.codec(), failure)));
                return Settled.APPLIED;
            }
            throw failure;
        }
        if (own.bounced()) {
            return Settled.BOUNCED;
        }
        return putsBack(stored) ? Settled.PUT_BACK : Settled.APPLIED;
    }

    /** Whether the Flow is ready again at once. */
    private static boolean putsBack(Outcome outcome) {
        return outcome instanceof ReleaseOutcome release
                && (release.runAtMs() == null || release.runAtMs() == 0L);
    }

    private void settle(ClaimedItem current, Outcome outcome) {
        if (outcome instanceof TransitionOutcome transition) {
            client.transition(
                    applyTransitionOutcome(
                                    TransitionOptions.builder(
                                            current.id(),
                                            current.state(),
                                            transition.toState(),
                                            current.leaseToken(),
                                            current.fencingToken()),
                                    transition)
                            .partitionKey(current.partitionKey())
                            .build());
        } else if (outcome instanceof CompleteOutcome complete) {
            client.complete(completeOptions(current, complete));
        } else if (outcome instanceof RetryOutcome retry) {
            client.retry(
                    applyRetryOutcome(
                                    RetryOptions.builder(
                                            current.id(),
                                            current.leaseToken(),
                                            current.fencingToken()),
                                    retry)
                            .partitionKey(current.partitionKey())
                            .error(retry.error())
                            .payload(retry.payload())
                            .build());
        } else if (outcome instanceof ReleaseOutcome release) {
            FlowReleases.release(client, current, release);
        } else if (outcome instanceof WaitForChildrenOutcome wait) {
            client.spawnChildren(wait.spawnOptions(current));
        } else if (outcome instanceof FailOutcome fail) {
            client.fail(failOptions(current, fail));
        }
    }

    private static void rethrowNonRetryable(
            Throwable failure, String flowId, boolean restoreInterrupt) {
        Throwable current = failure;
        java.util.Set<Throwable> seen =
                java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        while (current != null && seen.add(current)) {
            if (current instanceof InterruptedException) {
                if (restoreInterrupt) {
                    Thread.currentThread().interrupt();
                }
                throw new FerricStoreException(
                        "workflow handler was interrupted; no retry was written", failure);
            }
            if (current instanceof DurableMutationOutcomeUnknownException unknown) {
                throw unknown;
            }
            if (current instanceof CancellationException cancellation) {
                throw cancellation;
            }
            if (current instanceof FerricStoreException refusal && refusal.lost(flowId)) {
                throw refusal;
            }
            if (current instanceof Error error) {
                throw error;
            }
            current = current.getCause();
        }
        if (restoreInterrupt && Thread.currentThread().isInterrupted()) {
            throw new FerricStoreException(
                    "workflow handler was interrupted; no retry was written", failure);
        }
    }

    private static boolean isCancellationOrInterruption(Throwable failure) {
        Throwable current = failure;
        java.util.Set<Throwable> seen =
                java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        while (current != null && seen.add(current)) {
            if (current instanceof InterruptedException
                    || current instanceof CancellationException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static TransitionOptions.Builder applyTransitionOutcome(
            TransitionOptions.Builder builder, TransitionOutcome transition) {
        builder.payload(transition.payload());
        if (transition.runAtMs() != null) {
            builder.runAtMs(transition.runAtMs());
        }
        if (transition.priority() != null) {
            builder.priority(transition.priority());
        }
        return builder;
    }

    private static RetryOptions.Builder applyRetryOutcome(
            RetryOptions.Builder builder, RetryOutcome retry) {
        if (retry.runAtMs() != null) {
            builder.runAtMs(retry.runAtMs());
        }
        return builder;
    }

    private static CompleteOptions completeOptions(ClaimedItem claim, CompleteOutcome complete) {
        CompleteOptions.Builder options =
                CompleteOptions.builder(claim.id(), claim.leaseToken(), claim.fencingToken())
                        .partitionKey(claim.partitionKey())
                        .result(complete.result())
                        .payload(complete.payload());
        if (complete.ttlMs() != null) {
            options.ttlMs(complete.ttlMs());
        }
        return options.build();
    }

    private static FailOptions failOptions(ClaimedItem claim, FailOutcome fail) {
        FailOptions.Builder options =
                FailOptions.builder(claim.id(), claim.leaseToken(), claim.fencingToken())
                        .partitionKey(claim.partitionKey())
                        .error(fail.error())
                        .payload(fail.payload());
        if (fail.ttlMs() != null) {
            options.ttlMs(fail.ttlMs());
        }
        return options.build();
    }

    /** What one poll did so far. */
    private static final class Round {
        private int claimed;
        private int applied;
    }

    private enum Settled {
        APPLIED,
        // The handler released it for now, so it is ready again.
        PUT_BACK,
        // Returned to a state this worker does not handle; not counted as applied.
        BOUNCED,
        // The Flow is no longer this worker's; it is not counted.
        HANDED_BACK
    }

    /** What to run for a claimed Flow: one of the two handlers is there. */
    private record StateHandler(
            String state,
            WorkflowHandler handler,
            AsyncWorkflowHandler asyncHandler,
            boolean bounced) {}
}
