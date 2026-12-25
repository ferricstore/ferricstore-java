package com.ferricstore;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Takes Flows of a workflow, gives each to the handler of its state, and writes down what the
 * handler decides. Get it from {@link Workflow#worker(String, List)}.
 *
 * <p>Three things to know:
 *
 * <ul>
 *   <li>It does not wait for work. {@link #runOnce()} returns at once when nothing is due, so pause
 *       in your loop.
 *   <li>A Flow is held for the time in {@link #leaseMs(long)}, 30 seconds unless you set it. The
 *       worker does not extend it; a step does.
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
 * <p>A complete worker process. A client does not repair a lost connection, so the outer loop makes
 * a new one:
 *
 * <pre>{@code
 * while (running()) {
 *     try (FerricStoreClient connection =
 *             FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
 *         Workflow order = new WorkflowClient(connection).workflow("ship-order", "paid");
 *         order.state("paid", ctx -> Outcomes.transition("packed"));
 *         order.state("packed", ctx -> Outcomes.complete("shipped"));
 *         try (WorkflowWorkerSession session =
 *                 order.worker("shipper-1", null).concurrency(8).leaseMs(60_000).openSession()) {
 *             while (running()) {
 *                 if (session.runOnce() == 0) {
 *                     Thread.sleep(500);
 *                 }
 *             }
 *         }
 *     } catch (FerricStoreException problem) {
 *         System.err.println("connecting again soon: " + problem.getMessage());
 *         Thread.sleep(2_000);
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
    private final int batchSize;
    private final int concurrency;
    private final boolean virtualThreads;
    private final ExecutorService executor;
    private final long leaseMs;
    private final Boolean reclaimExpired;
    private final String partitionKey;
    private final ClaimPreference preference;

    WorkflowWorker(
            FerricStoreClient client,
            String type,
            String worker,
            List<String> states,
            Map<String, WorkflowHandler> handlers,
            Map<String, AsyncWorkflowHandler> asyncHandlers) {
        this(
                client,
                type,
                worker,
                states,
                handlers,
                asyncHandlers,
                WorkerExecutors.DEFAULT_BATCH_SIZE,
                1,
                false,
                null,
                30_000,
                null,
                null,
                ClaimPreference.NONE);
    }

    private WorkflowWorker(
            FerricStoreClient client,
            String type,
            String worker,
            List<String> states,
            Map<String, WorkflowHandler> handlers,
            Map<String, AsyncWorkflowHandler> asyncHandlers,
            int batchSize,
            int concurrency,
            boolean virtualThreads,
            ExecutorService executor,
            long leaseMs,
            Boolean reclaimExpired,
            String partitionKey,
            ClaimPreference preference) {
        this.client = client;
        this.type = type;
        this.worker = worker;
        this.states = states;
        this.handlers = handlers;
        this.asyncHandlers = asyncHandlers;
        this.batchSize = batchSize;
        this.concurrency = concurrency;
        this.virtualThreads = virtualThreads;
        this.executor = executor;
        this.leaseMs = leaseMs;
        this.reclaimExpired = reclaimExpired;
        this.partitionKey = partitionKey;
        this.preference = preference;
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
        WorkerExecutors.requirePositive("batchSize", batchSize);
        return new WorkflowWorker(
                client,
                type,
                worker,
                states,
                handlers,
                asyncHandlers,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                leaseMs,
                reclaimExpired,
                partitionKey,
                preference);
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
        WorkerExecutors.requirePositive("concurrency", concurrency);
        return new WorkflowWorker(
                client,
                type,
                worker,
                states,
                handlers,
                asyncHandlers,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                leaseMs,
                reclaimExpired,
                partitionKey,
                preference);
    }

    /**
     * Runs handlers on virtual threads, which is right for many Flows that mostly wait for other
     * systems. It replaces an {@link #executor(ExecutorService)}.
     *
     * @return a new worker with this setting; the one you called stays as it is. Opening a session
     *     throws {@link UnsupportedOperationException} on Java older than 21
     */
    public WorkflowWorker virtualThreads() {
        return new WorkflowWorker(
                client,
                type,
                worker,
                states,
                handlers,
                asyncHandlers,
                batchSize,
                concurrency,
                true,
                null,
                leaseMs,
                reclaimExpired,
                partitionKey,
                preference);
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
        if (executor == null) {
            throw new IllegalArgumentException("executor cannot be null");
        }
        return new WorkflowWorker(
                client,
                type,
                worker,
                states,
                handlers,
                asyncHandlers,
                batchSize,
                concurrency,
                false,
                executor,
                leaseMs,
                reclaimExpired,
                partitionKey,
                preference);
    }

    /**
     * How long the worker holds a Flow, and what a step renews it to. Choose it longer than your
     * longest step usually takes: when it ends too early, another worker does the same step again.
     *
     * <p>The carrier sometimes takes a minute to answer:
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorker shipper = order.worker("shipper-1", null).leaseMs(180_000);
     * }</pre>
     *
     * @param value milliseconds; the default is 30,000
     * @return a new worker with this setting; the one you called stays as it is
     * @throws IllegalArgumentException if the number is not positive
     */
    public WorkflowWorker leaseMs(long value) {
        FlowValidation.requirePositive(value, "leaseMs");
        return new WorkflowWorker(
                client,
                type,
                worker,
                states,
                handlers,
                asyncHandlers,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                value,
                reclaimExpired,
                partitionKey,
                preference);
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
        return new WorkflowWorker(
                client,
                type,
                worker,
                states,
                handlers,
                asyncHandlers,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                leaseMs,
                value,
                partitionKey,
                preference);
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
        FlowValidation.requireText(value, "partitionKey");
        return new WorkflowWorker(
                client,
                type,
                worker,
                states,
                handlers,
                asyncHandlers,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                leaseMs,
                reclaimExpired,
                value,
                preference);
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
        return prefer(ClaimPreference.of(partitions, preference.windowMs()));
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
        return prefer(new ClaimPreference(partitions, preference.windowMs()));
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
        return prefer(new ClaimPreference(preference.partitions(), value));
    }

    private WorkflowWorker prefer(ClaimPreference next) {
        return new WorkflowWorker(
                client,
                type,
                worker,
                states,
                handlers,
                asyncHandlers,
                batchSize,
                concurrency,
                virtualThreads,
                executor,
                leaseMs,
                reclaimExpired,
                partitionKey,
                next);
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
    public CompletableFuture<Integer> runOnceAsync(Executor executor) {
        if (executor == null) {
            throw new IllegalArgumentException("executor cannot be null");
        }
        requireDispatchingExecutor(executor);
        return runStatesAsync(0, 0, executor);
    }

    private static void requireDispatchingExecutor(Executor executor) {
        Thread caller = Thread.currentThread();
        java.util.concurrent.atomic.AtomicBoolean inline =
                new java.util.concurrent.atomic.AtomicBoolean();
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
        return WorkerExecutorLease.create(concurrency, virtualThreads, executor);
    }

    HeldFlows holdFlows() {
        return new HeldFlows(client);
    }

    int runOnce(WorkerExecutorLease executorLease, HeldFlows flows) {
        int applied = 0;
        for (String state : states) {
            if (!handles(state)) {
                throw new FerricStoreException("no workflow handler for state " + state);
            }
            int claimed = 0;
            while (claimed < batchSize) {
                int claimLimit = Math.min(concurrency, batchSize - claimed);
                List<HeldFlows.Held> jobs = flows.claim(() -> claim(state, claimLimit));
                if (jobs.isEmpty()) {
                    break;
                }
                claimed += jobs.size();
                applied +=
                        (int)
                                WorkerExecutors.run(
                                                jobs,
                                                concurrency,
                                                executorLease,
                                                job -> apply(job, handlerFor(job.job(), state)))
                                        .stream()
                                        .filter(settled -> settled)
                                        .count();
                if (jobs.size() < claimLimit) {
                    break;
                }
            }
        }
        return applied;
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
        if (states.contains(state) && handles(state)) {
            return new StateHandler(state, handlers.get(state), asyncHandlers.get(state));
        }
        String back = state;
        return new StateHandler(back, context -> Outcomes.transition(back), null);
    }

    private List<FlowRecord> claim(String state, int limit) {
        List<FlowRecord> jobs = client.claimDue(claimOptions(state, limit));
        requireClaimLimit(jobs, limit);
        return jobs;
    }

    private ClaimDueOptions claimOptions(String state, int claimLimit) {
        ClaimDueOptions.Builder claim =
                ClaimDueOptions.builder(type, worker)
                        .state(state)
                        .partitionKey(partitionKey)
                        .payload(true)
                        .leaseMs(leaseMs)
                        .limit(claimLimit);
        if (reclaimExpired != null) {
            claim.reclaimExpired(reclaimExpired);
        }
        return preference.addTo(claim).build();
    }

    private CompletableFuture<Integer> runStatesAsync(
            int stateIndex, int applied, Executor handlerExecutor) {
        if (stateIndex == states.size()) {
            return CompletableFuture.completedFuture(applied);
        }
        String state = states.get(stateIndex);
        if (!handles(state)) {
            return CompletableFuture.failedFuture(
                    new FerricStoreException("no workflow handler for state " + state));
        }
        return runStateBatchesAsync(stateIndex, applied, 0, state, handlerExecutor);
    }

    private CompletableFuture<Integer> runStateBatchesAsync(
            int stateIndex,
            int applied,
            int handledForState,
            String state,
            Executor handlerExecutor) {
        if (handledForState >= batchSize) {
            return runStatesAsync(stateIndex + 1, applied + handledForState, handlerExecutor);
        }
        int claimLimit = Math.min(concurrency, batchSize - handledForState);
        CompletableFuture<List<FlowRecord>> claimed;
        try {
            claimed = client.claimDueAsyncForWorker(claimOptions(state, claimLimit));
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
                                handledForState,
                                state,
                                handlerExecutor));
    }

    private CompletableFuture<Integer> continueStateBatchAsync(
            List<FlowRecord> jobs,
            int claimLimit,
            int stateIndex,
            int applied,
            int handledForState,
            String state,
            Executor handlerExecutor) {
        requireClaimLimit(jobs, claimLimit);
        if (jobs.isEmpty()) {
            return runStatesAsync(stateIndex + 1, applied + handledForState, handlerExecutor);
        }
        return AsyncFutures.compose(
                runJobsAsync(jobs, 0, state, handlerExecutor),
                handled -> {
                    int totalForState = handledForState + handled;
                    if (jobs.size() < claimLimit || totalForState >= batchSize) {
                        return runStatesAsync(
                                stateIndex + 1, applied + totalForState, handlerExecutor);
                    }
                    return runStateBatchesAsync(
                            stateIndex, applied, totalForState, state, handlerExecutor);
                });
    }

    private static void requireClaimLimit(List<FlowRecord> jobs, int claimLimit) {
        if (jobs.size() > claimLimit) {
            throw new FerricStoreException("FLOW.CLAIM_DUE returned more jobs than requested");
        }
    }

    private CompletableFuture<Integer> runJobsAsync(
            List<FlowRecord> jobs, int offset, String state, Executor handlerExecutor) {
        if (offset >= jobs.size()) {
            return CompletableFuture.completedFuture(jobs.size());
        }
        int end = Math.min(jobs.size(), offset + concurrency);
        List<CompletableFuture<Void>> wave =
                jobs.subList(offset, end).stream()
                        .map(job -> applyAsync(job, handlerFor(job, state), handlerExecutor))
                        .toList();
        return AsyncFutures.compose(
                AsyncFutures.sequence(wave),
                ignored -> runJobsAsync(jobs, end, state, handlerExecutor));
    }

    private CompletableFuture<Void> applyAsync(
            FlowRecord job, StateHandler own, Executor handlerExecutor) {
        WorkflowContext context =
                new WorkflowContext(
                        client,
                        job,
                        own.state(),
                        DurableStepOptions.builder().leaseMs(leaseMs).build(),
                        handlerExecutor);
        CompletableFuture<Outcome> handled =
                invokeHandlerAsync(context, own.handler(), own.asyncHandler(), handlerExecutor);
        CompletableFuture<Void> result = new CompletableFuture<>();
        AtomicReference<CompletableFuture<?>> active = new AtomicReference<>(handled);
        handled.whenComplete(
                (outcome, handlerFailure) -> {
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
                                                    .error(errorPayload(failure))
                                                    .build());
                            active.set(retry);
                            if (result.isCancelled()) {
                                retry.cancel(false);
                                return;
                            }
                            completeVoid(retry, result);
                            return;
                        }
                        CompletableFuture<Object> mutation =
                                applyOutcomeAsync(context.claimForFinalization(), outcome);
                        active.set(mutation);
                        if (result.isCancelled()) {
                            mutation.cancel(false);
                            return;
                        }
                        completeVoid(mutation, result);
                    } catch (RuntimeException | Error terminal) {
                        result.completeExceptionally(terminal);
                    }
                });
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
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
        java.util.concurrent.atomic.AtomicBoolean dispatchReturned =
                new java.util.concurrent.atomic.AtomicBoolean();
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
            return client.completeAsyncForWorker(
                    CompleteOptions.builder(
                                    current.id(), current.leaseToken(), current.fencingToken())
                            .partitionKey(current.partitionKey())
                            .result(complete.result())
                            .payload(complete.payload())
                            .build());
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
            return client.failAsyncForWorker(
                    FailOptions.builder(current.id(), current.leaseToken(), current.fencingToken())
                            .partitionKey(current.partitionKey())
                            .error(fail.error())
                            .payload(fail.payload())
                            .build());
        }
        return CompletableFuture.completedFuture(null);
    }

    private static void completeVoid(
            CompletableFuture<?> source, CompletableFuture<Void> destination) {
        source.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) {
                        destination.complete(null);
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
    private boolean apply(HeldFlows.Held flow, StateHandler own) {
        WorkflowContext context =
                new WorkflowContext(
                        client,
                        flow.job(),
                        own.state(),
                        DurableStepOptions.builder().leaseMs(leaseMs).build());
        if (!flow.start(context::heldClaim)) {
            return false;
        }
        try {
            return handle(flow, context, own.handler(), own.asyncHandler());
        } finally {
            flow.leave();
        }
    }

    private boolean handle(
            HeldFlows.Held flow,
            WorkflowContext context,
            WorkflowHandler handler,
            AsyncWorkflowHandler asyncHandler) {
        Outcome outcome;
        try {
            outcome =
                    handler != null
                            ? handler.handle(context)
                            : AsyncFutures.await(
                                    stage(asyncHandler.handle(context)),
                                    "asynchronous workflow handler was interrupted");
        } catch (Exception failure) {
            if (isCancellationOrInterruption(failure) || Thread.currentThread().isInterrupted()) {
                context.cancelActiveMutation();
            }
            if (!flow.finish()) {
                context.cancelActiveMutation();
                return false;
            }
            rethrowNonRetryable(failure, flow.job().id(), true);
            ClaimedItem current = context.claimForFinalization();
            client.retry(
                    RetryOptions.builder(current.id(), current.leaseToken(), current.fencingToken())
                            .partitionKey(current.partitionKey())
                            .error(errorPayload(failure))
                            .build());
            return true;
        }
        if (!flow.finish()) {
            context.cancelActiveMutation();
            return false;
        }
        settle(context.claimForFinalization(), outcome);
        return true;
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
            client.complete(
                    CompleteOptions.builder(
                                    current.id(), current.leaseToken(), current.fencingToken())
                            .partitionKey(current.partitionKey())
                            .result(complete.result())
                            .payload(complete.payload())
                            .build());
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
            client.fail(
                    FailOptions.builder(current.id(), current.leaseToken(), current.fencingToken())
                            .partitionKey(current.partitionKey())
                            .error(fail.error())
                            .payload(fail.payload())
                            .build());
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

    private static Map<String, String> errorPayload(Throwable e) {
        return Map.of("message", String.valueOf(e.getMessage()), "type", e.getClass().getName());
    }

    /** What to run for a claimed Flow: one of the two handlers is there. */
    private record StateHandler(
            String state, WorkflowHandler handler, AsyncWorkflowHandler asyncHandler) {}
}
