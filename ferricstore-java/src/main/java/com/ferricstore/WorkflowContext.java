package com.ferricstore;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

/**
 * The Flow a handler works on: its payload, its state, and the steps you do with it.
 *
 * <p>A <em>step</em> does something and stores the result with the Flow, so it is not done again
 * when the worker crashes later. Each step moves the Flow to another state. When something fails
 * after a step, the Flow is tried again <strong>in the state the step led to</strong>, so register
 * a handler for that state too.
 *
 * <p>One step at a time: a second one while the first still runs is refused.
 *
 * <p>Charge the card once, whatever happens later:
 *
 * <pre>{@code
 * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
 * WorkflowHandler ship = ctx -> Outcomes.complete("shipped");
 * order.state("paid", ctx -> {
 *     String receipt = ctx.step("charge:v1", () -> "receipt-" + ctx.id(), "charged", String.class);
 *     System.out.println("charged, " + receipt);
 *     return ship.handle(ctx);
 * });
 * order.state("charged", ship); // goes on here when "ship" failed after the charge
 * }</pre>
 */
public final class WorkflowContext {
    private static final int MUTATION_IDLE = 0;
    private static final int MUTATION_ACTIVE = 1;
    private static final int MUTATION_FINALIZING = 2;

    private final FerricStoreClient client;
    private final FlowRecord job;
    private final DurableStepOptions defaultStepOptions;
    private final Executor continuationExecutor;
    private final LongConsumer onLeaseChange;
    private final AtomicInteger mutationState = new AtomicInteger(MUTATION_IDLE);
    private final AtomicReference<ContextMutationFuture<?>> activeMutation =
            new AtomicReference<>();
    private final AtomicReference<ClaimedItem> claim = new AtomicReference<>();
    private final AtomicReference<DurableMutationOutcomeUnknownException> invalidClaimFailure =
            new AtomicReference<>();

    WorkflowContext(FerricStoreClient client, FlowRecord job, String state) {
        this(
                client,
                job,
                state,
                DurableStepOptions.defaults(),
                java.util.concurrent.ForkJoinPool.commonPool(),
                WorkflowContext::ignoreLeaseChange);
    }

    WorkflowContext(
            FerricStoreClient client,
            FlowRecord job,
            String state,
            DurableStepOptions defaultStepOptions) {
        this(
                client,
                job,
                state,
                defaultStepOptions,
                java.util.concurrent.ForkJoinPool.commonPool(),
                WorkflowContext::ignoreLeaseChange);
    }

    WorkflowContext(
            FerricStoreClient client,
            FlowRecord job,
            String state,
            DurableStepOptions defaultStepOptions,
            Executor continuationExecutor) {
        this(
                client,
                job,
                state,
                defaultStepOptions,
                continuationExecutor,
                WorkflowContext::ignoreLeaseChange);
    }

    WorkflowContext(
            FerricStoreClient client,
            FlowRecord job,
            String state,
            DurableStepOptions defaultStepOptions,
            Executor continuationExecutor,
            LongConsumer onLeaseChange) {
        this.client = client;
        this.job = job;
        this.defaultStepOptions =
                java.util.Objects.requireNonNull(defaultStepOptions, "defaultStepOptions");
        this.continuationExecutor =
                java.util.Objects.requireNonNull(continuationExecutor, "continuationExecutor");
        this.onLeaseChange = java.util.Objects.requireNonNull(onLeaseChange, "onLeaseChange");
        String runState = job.runState() == null ? state : job.runState();
        claim.set(
                new ClaimedItem(
                        job.id(),
                        job.leaseToken(),
                        job.fencingToken(),
                        job.partitionKey(),
                        job.type(),
                        "running",
                        runState,
                        job.payload(),
                        job.attributes()));
    }

    /**
     * The connection the worker uses, for other commands within a handler.
     *
     * @return the client; do not close it
     */
    public FerricStoreClient client() {
        return client;
    }

    /**
     * The Flow as it was when the worker claimed it. After a step its tokens are out of date: use
     * {@link #claim()} for commands.
     *
     * @return the Flow
     */
    public FlowRecord job() {
        return job;
    }

    /**
     * The Flow's name. Build idempotency keys for other systems from it.
     *
     * @return the id
     */
    public String id() {
        return job.id();
    }

    /**
     * The input of the work, decoded.
     *
     * @return the payload, or {@code null} when there is none
     */
    public Object payload() {
        return job.payload();
    }

    /**
     * The state the Flow is in now: the one it was claimed from, or the one the last step led to.
     *
     * @return the state
     * @throws DurableMutationOutcomeUnknownException if a step broke off and nobody knows whether
     *     it was stored
     */
    public String state() {
        return claim().runState();
    }

    /**
     * The partition the Flow is in. Commands about the Flow need it.
     *
     * @return the partition key
     * @throws DurableMutationOutcomeUnknownException if a step broke off and nobody knows whether
     *     it was stored
     */
    public String partitionKey() {
        return claim().partitionKey();
    }

    /**
     * The Flow with its present tokens, for commands of your own within a handler.
     *
     * <p>A step that takes longer than the lease:
     *
     * <pre>{@code
     * WorkflowHandler encode = ctx -> {
     *     ClaimedItem held = ctx.claim();
     *     ctx.client().extendLease(held.id(), held.leaseToken(), held.fencingToken(),
     *             600_000, held.partitionKey());
     *     return Outcomes.complete("encoded");
     * };
     * }</pre>
     *
     * @return the Flow and its tokens
     * @throws DurableMutationOutcomeUnknownException if a step broke off and nobody knows whether
     *     it was stored
     */
    public ClaimedItem claim() {
        DurableMutationOutcomeUnknownException invalid = invalidClaimFailure.get();
        if (invalid != null) {
            throw invalid;
        }
        return claim.get();
    }

    /** The claim as last renewed, also when a mutation's outcome is unknown. */
    ClaimedItem heldClaim() {
        return claim.get();
    }

    ClaimedItem claimForFinalization() {
        DurableMutationOutcomeUnknownException invalid = invalidClaimFailure.get();
        if (invalid != null) {
            throw invalid;
        }
        if (mutationState.compareAndSet(MUTATION_IDLE, MUTATION_FINALIZING)) {
            return claim();
        }
        if (mutationState.compareAndSet(MUTATION_ACTIVE, MUTATION_FINALIZING)) {
            DurableMutationOutcomeUnknownException failure =
                    invalidateClaim(
                            new IllegalStateException(
                                    "workflow handler returned while a durable mutation was still active"));
            ContextMutationFuture<?> current = activeMutation.get();
            if (current != null) {
                current.abandon(failure);
            }
            throw failure;
        }
        throw new IllegalStateException("workflow context is already finalizing");
    }

    void cancelActiveMutation() {
        java.util.concurrent.CancellationException cancelled =
                new java.util.concurrent.CancellationException(
                        "asynchronous workflow execution was cancelled");
        invalidateClaim(cancelled);
        mutationState.set(MUTATION_FINALIZING);
        ContextMutationFuture<?> current = activeMutation.get();
        if (current != null) {
            current.cancel(false);
        }
    }

    /**
     * Moves the Flow to its next state and goes on in this handler. If something fails later, the
     * Flow is tried again from there.
     *
     * <pre>{@code
     * WorkflowHandler ship = ctx -> {
     *     ctx.advance("labelled");
     *     return Outcomes.complete("shipped");
     * };
     * }</pre>
     *
     * @param toState the next state
     * @return the Flow with its new tokens; the context keeps them for you
     * @throws StaleLeaseException if you do not hold the Flow any more. Let it out of the handler
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way. Let it out of the handler: the lease ends, and the next claim finds out
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public ClaimedItem advance(String toState) {
        return advance(toState, defaultStepOptions);
    }

    /**
     * Moves the Flow to its next state and holds it for as long as you say.
     *
     * <pre>{@code
     * WorkflowHandler encode = ctx -> {
     *     ctx.advance("encoding", DurableStepOptions.builder().leaseMs(600_000).build());
     *     return Outcomes.complete("encoded");
     * };
     * }</pre>
     *
     * @param toState the next state
     * @param options how long to hold the Flow; without it the worker's lease counts
     * @return the Flow with its new tokens; the context keeps them for you
     * @throws StaleLeaseException if you do not hold the Flow any more. Let it out of the handler
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way. Let it out of the handler: the lease ends, and the next claim finds out
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public ClaimedItem advance(String toState, DurableStepOptions options) {
        return mutate(() -> retain(client.advance(claim(), toState, options), options));
    }

    /**
     * Moves the Flow to its next state without blocking.
     *
     * <pre>{@code
     * AsyncWorkflowHandler ship = ctx ->
     *         ctx.advanceAsync("labelled").thenApply(claim -> Outcomes.complete("shipped"));
     * }</pre>
     *
     * @param toState the next state
     * @return a future with the Flow and its new tokens. Do not cancel it or give it a time limit
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public CompletableFuture<ClaimedItem> advanceAsync(String toState) {
        return advanceAsync(toState, defaultStepOptions);
    }

    /**
     * Moves the Flow to its next state without blocking, and holds it for as long as you say.
     *
     * <pre>{@code
     * AsyncWorkflowHandler encode = ctx ->
     *         ctx.advanceAsync("encoding", DurableStepOptions.builder().leaseMs(600_000).build())
     *                 .thenApply(claim -> Outcomes.complete("encoded"));
     * }</pre>
     *
     * @param toState the next state
     * @param options how long to hold the Flow; without it the worker's lease counts
     * @return a future with the Flow and its new tokens. Do not cancel it or give it a time limit
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public CompletableFuture<ClaimedItem> advanceAsync(String toState, DurableStepOptions options) {
        return mutateAsync(
                () ->
                        AsyncFutures.map(
                                client.advanceAsync(claim(), toState, options),
                                refreshed -> retain(refreshed, options)));
    }

    /**
     * Does a piece of work and stores its result with the Flow, so it is not done again when the
     * worker crashes later. If the result is stored already, the work is not done and you get the
     * stored one.
     *
     * <p>Between the work and the storing there is a small gap, so give other systems the same
     * idempotency key every time. {@link #step(String, Callable, String, Class)} gives you the
     * result as your own type.
     *
     * <pre>{@code
     * WorkflowHandler ship = ctx -> {
     *     Object label = ctx.step("buy-label:v1", () -> "label for " + ctx.id(), "labelled");
     *     return Outcomes.complete(label);
     * };
     * }</pre>
     *
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}
     * @param toState the state the Flow goes to when the step is stored
     * @return the result, as the codec decodes it
     * @throws StaleLeaseException if you do not hold the Flow any more. Let it out of the handler
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way. Let it out of the handler: the lease ends, and the next claim finds out
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public Object step(String name, Callable<?> run, String toState) {
        return step(name, run, toState, defaultStepOptions);
    }

    /**
     * Does a piece of work, stores its result, and holds the Flow for as long as you say. The lease
     * is renewed before the work starts and again when the result is stored. See {@link
     * #step(String, Callable, String)}.
     *
     * <pre>{@code
     * DurableStepOptions tenMinutes = DurableStepOptions.builder().leaseMs(600_000).build();
     * WorkflowHandler encode = ctx -> Outcomes.complete(
     *         ctx.step("encode:v1", () -> "s3://videos/" + ctx.id(), "encoded", tenMinutes));
     * }</pre>
     *
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}
     * @param toState the state the Flow goes to when the step is stored
     * @param options how long to hold the Flow; without it the worker's lease counts
     * @return the result, as the codec decodes it
     * @throws StaleLeaseException if you do not hold the Flow any more. Let it out of the handler
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way. Let it out of the handler: the lease ends, and the next claim finds out
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public Object step(String name, Callable<?> run, String toState, DurableStepOptions options) {
        return mutate(
                () ->
                        retainResult(
                                client.durableSteps()
                                        .stepWithLeaseListener(
                                                claim(),
                                                name,
                                                run,
                                                toState,
                                                options,
                                                onLeaseChange),
                                options));
    }

    /**
     * Does a piece of work, stores its result with the Flow, and gives it to you as your own type.
     * If the result is stored already, the work is not done again.
     *
     * <pre>{@code
     * WorkflowHandler ship = ctx -> {
     *     String receipt = ctx.step("charge:v1", () -> "receipt-" + ctx.id(), "charged", String.class);
     *     return Outcomes.complete(Map.of("receipt", receipt));
     * };
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}, unless the class is {@code Void.class}
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @return the result
     * @throws StaleLeaseException if you do not hold the Flow any more. Let it out of the handler
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way. Let it out of the handler: the lease ends, and the next claim finds out
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> T step(String name, Callable<? extends T> run, String toState, Class<T> type) {
        return step(name, run, toState, type, defaultStepOptions);
    }

    /**
     * Does a piece of work, stores its result as your own type, and holds the Flow for as long as
     * you say. See {@link #step(String, Callable, String, Class)}.
     *
     * <pre>{@code
     * DurableStepOptions tenMinutes = DurableStepOptions.builder().leaseMs(600_000).build();
     * WorkflowHandler encode = ctx -> Outcomes.complete(ctx.step(
     *         "encode:v1", () -> "s3://videos/" + ctx.id(), "encoded", String.class, tenMinutes));
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}, unless the class is {@code Void.class}
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @param options how long to hold the Flow; without it the worker's lease counts
     * @return the result
     * @throws StaleLeaseException if you do not hold the Flow any more. Let it out of the handler
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way. Let it out of the handler: the lease ends, and the next claim finds out
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> T step(
            String name,
            Callable<? extends T> run,
            String toState,
            Class<T> type,
            DurableStepOptions options) {
        return mutate(
                () ->
                        retainResult(
                                client.durableSteps()
                                        .stepWithLeaseListener(
                                                claim(),
                                                name,
                                                run,
                                                toState,
                                                options,
                                                type,
                                                onLeaseChange),
                                options));
    }

    /**
     * Does a piece of work and reads its stored result with a decoder of yours, for types that a
     * class cannot name.
     *
     * <pre>{@code
     * WorkflowHandler weigh = ctx -> {
     *     int grams = ctx.step("weigh:v1", () -> 1200, "weighed",
     *             bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8)));
     *     return Outcomes.complete(grams);
     * };
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @return the result
     * @throws StaleLeaseException if you do not hold the Flow any more. Let it out of the handler
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way. Let it out of the handler: the lease ends, and the next claim finds out
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> T step(
            String name,
            Callable<? extends T> run,
            String toState,
            DurableResultDecoder<T> resultDecoder) {
        return step(name, run, toState, resultDecoder, defaultStepOptions);
    }

    /**
     * Does a piece of work, reads its stored result with a decoder of yours, and holds the Flow for
     * as long as you say.
     *
     * <pre>{@code
     * DurableResultDecoder<Integer> number =
     *         bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
     * WorkflowHandler weigh = ctx -> Outcomes.complete(ctx.step("weigh:v1", () -> 1200, "weighed",
     *         number, DurableStepOptions.builder().leaseMs(60_000).build()));
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @param options how long to hold the Flow; without it the worker's lease counts
     * @return the result
     * @throws StaleLeaseException if you do not hold the Flow any more. Let it out of the handler
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way. Let it out of the handler: the lease ends, and the next claim finds out
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> T step(
            String name,
            Callable<? extends T> run,
            String toState,
            DurableResultDecoder<T> resultDecoder,
            DurableStepOptions options) {
        return mutate(
                () ->
                        retainResult(
                                client.durableSteps()
                                        .stepWithLeaseListener(
                                                claim(),
                                                name,
                                                run,
                                                toState,
                                                options,
                                                resultDecoder,
                                                onLeaseChange),
                                options));
    }

    /**
     * Does a piece of work that ends later and stores its result with the Flow, without blocking a
     * thread. It works like {@link #step(String, Callable, String)}.
     *
     * <pre>{@code
     * AsyncWorkflowHandler ship = ctx -> ctx.stepAsync("buy-label:v1",
     *                 () -> CompletableFuture.supplyAsync(() -> "label for " + ctx.id()), "labelled")
     *         .thenApply(Outcomes::complete);
     * }</pre>
     *
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already, and it must not block
     * @param toState the state the Flow goes to when the step is stored
     * @return a future with the result. It fails with the exceptions that {@link #step(String,
     *     Callable, String, Class)} throws. Do not cancel it or give it a time limit: then nobody
     *     knows whether the step was stored, and the Flow is lost for this handler
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public CompletableFuture<Object> stepAsync(
            String name, Supplier<? extends CompletionStage<?>> run, String toState) {
        return stepAsync(name, run, toState, defaultStepOptions, continuationExecutor);
    }

    /**
     * Does a piece of work that ends later, and holds the Flow for as long as you say.
     *
     * <pre>{@code
     * DurableStepOptions tenMinutes = DurableStepOptions.builder().leaseMs(600_000).build();
     * AsyncWorkflowHandler encode = ctx -> ctx.stepAsync("encode:v1",
     *                 () -> CompletableFuture.supplyAsync(() -> "s3://videos/" + ctx.id()),
     *                 "encoded", tenMinutes)
     *         .thenApply(Outcomes::complete);
     * }</pre>
     *
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already, and it must not block
     * @param toState the state the Flow goes to when the step is stored
     * @param options how long to hold the Flow; without it the worker's lease counts
     * @return a future with the result. It fails with the exceptions that {@link #step(String,
     *     Callable, String, Class)} throws. Do not cancel it or give it a time limit: then nobody
     *     knows whether the step was stored, and the Flow is lost for this handler
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public CompletableFuture<Object> stepAsync(
            String name,
            Supplier<? extends CompletionStage<?>> run,
            String toState,
            DurableStepOptions options) {
        return stepAsync(name, run, toState, options, continuationExecutor);
    }

    /**
     * Does a piece of work that ends later, started on a pool of yours. Use it when starting the
     * work blocks.
     *
     * <pre>{@code
     * ExecutorService pool = Executors.newFixedThreadPool(4);
     * AsyncWorkflowHandler ship = ctx -> ctx.stepAsync("buy-label:v1",
     *                 () -> CompletableFuture.completedFuture("label for " + ctx.id()),
     *                 "labelled", DurableStepOptions.defaults(), pool)
     *         .thenApply(Outcomes::complete);
     * }</pre>
     *
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result; it is not called when
     *     the result is stored already
     * @param toState the state the Flow goes to when the step is stored
     * @param options how long to hold the Flow
     * @param closureExecutor where {@code run} is called. It must hand the work to another thread.
     *     It is not closed
     * @return a future with the result. It fails with the exceptions that {@link #step(String,
     *     Callable, String, Class)} throws. Do not cancel it or give it a time limit: then nobody
     *     knows whether the step was stored, and the Flow is lost for this handler
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public CompletableFuture<Object> stepAsync(
            String name,
            Supplier<? extends CompletionStage<?>> run,
            String toState,
            DurableStepOptions options,
            Executor closureExecutor) {
        return mutateAsync(
                () ->
                        retainResultAsync(
                                client.durableSteps()
                                        .stepAsyncWithLeaseListener(
                                                claim(),
                                                name,
                                                run,
                                                toState,
                                                options,
                                                closureExecutor,
                                                onLeaseChange),
                                options));
    }

    /**
     * Does a piece of work that ends later and gives you the result as your own type.
     *
     * <pre>{@code
     * AsyncWorkflowHandler ship = ctx -> ctx.stepAsync("charge:v1",
     *                 () -> CompletableFuture.supplyAsync(() -> "receipt-" + ctx.id()),
     *                 "charged", String.class)
     *         .thenApply(receipt -> Outcomes.complete(Map.of("receipt", receipt)));
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already, and it must not block
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @return a future with the result. It fails with the exceptions that {@link #step(String,
     *     Callable, String, Class)} throws. Do not cancel it or give it a time limit: then nobody
     *     knows whether the step was stored, and the Flow is lost for this handler
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> CompletableFuture<T> stepAsync(
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            Class<T> type) {
        return stepAsync(name, run, toState, type, defaultStepOptions, continuationExecutor);
    }

    /**
     * Does a piece of work that ends later, with the result as your own type, and holds the Flow
     * for as long as you say.
     *
     * <pre>{@code
     * DurableStepOptions tenMinutes = DurableStepOptions.builder().leaseMs(600_000).build();
     * AsyncWorkflowHandler encode = ctx -> ctx.stepAsync("encode:v1",
     *                 () -> CompletableFuture.supplyAsync(() -> "s3://videos/" + ctx.id()),
     *                 "encoded", String.class, tenMinutes)
     *         .thenApply(Outcomes::complete);
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already, and it must not block
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @param options how long to hold the Flow; without it the worker's lease counts
     * @return a future with the result. It fails with the exceptions that {@link #step(String,
     *     Callable, String, Class)} throws. Do not cancel it or give it a time limit: then nobody
     *     knows whether the step was stored, and the Flow is lost for this handler
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> CompletableFuture<T> stepAsync(
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            Class<T> type,
            DurableStepOptions options) {
        return stepAsync(name, run, toState, type, options, continuationExecutor);
    }

    /**
     * Does a piece of work that ends later, with the result as your own type, started on a pool of
     * yours.
     *
     * <pre>{@code
     * ExecutorService pool = Executors.newFixedThreadPool(4);
     * AsyncWorkflowHandler ship = ctx -> ctx.stepAsync("charge:v1",
     *                 () -> CompletableFuture.completedFuture("receipt-" + ctx.id()),
     *                 "charged", String.class, DurableStepOptions.defaults(), pool)
     *         .thenApply(Outcomes::complete);
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result; it is not called when
     *     the result is stored already
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @param options how long to hold the Flow
     * @param closureExecutor where {@code run} is called. It must hand the work to another thread.
     *     It is not closed
     * @return a future with the result. It fails with the exceptions that {@link #step(String,
     *     Callable, String, Class)} throws. Do not cancel it or give it a time limit: then nobody
     *     knows whether the step was stored, and the Flow is lost for this handler
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> CompletableFuture<T> stepAsync(
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            Class<T> type,
            DurableStepOptions options,
            Executor closureExecutor) {
        return mutateAsync(
                () ->
                        retainResultAsync(
                                client.durableSteps()
                                        .stepAsyncWithLeaseListener(
                                                claim(),
                                                name,
                                                run,
                                                toState,
                                                options,
                                                closureExecutor,
                                                type,
                                                onLeaseChange),
                                options));
    }

    /**
     * Does a piece of work that ends later and reads its stored result with a decoder of yours.
     *
     * <pre>{@code
     * DurableResultDecoder<Integer> number =
     *         bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
     * AsyncWorkflowHandler weigh = ctx -> ctx.stepAsync("weigh:v1",
     *                 () -> CompletableFuture.completedFuture(1200), "weighed", number)
     *         .thenApply(Outcomes::complete);
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already, and it must not block
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @return a future with the result. It fails with the exceptions that {@link #step(String,
     *     Callable, String, Class)} throws. Do not cancel it or give it a time limit: then nobody
     *     knows whether the step was stored, and the Flow is lost for this handler
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> CompletableFuture<T> stepAsync(
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            DurableResultDecoder<T> resultDecoder) {
        return stepAsync(name, run, toState, resultDecoder, defaultStepOptions);
    }

    /**
     * Does a piece of work that ends later, reads its stored result with a decoder of yours, and
     * holds the Flow for as long as you say.
     *
     * <pre>{@code
     * DurableResultDecoder<Integer> number =
     *         bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
     * AsyncWorkflowHandler weigh = ctx -> ctx.stepAsync("weigh:v1",
     *                 () -> CompletableFuture.completedFuture(1200), "weighed", number,
     *                 DurableStepOptions.builder().leaseMs(60_000).build())
     *         .thenApply(Outcomes::complete);
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already, and it must not block
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @param options how long to hold the Flow; without it the worker's lease counts
     * @return a future with the result. It fails with the exceptions that {@link #step(String,
     *     Callable, String, Class)} throws. Do not cancel it or give it a time limit: then nobody
     *     knows whether the step was stored, and the Flow is lost for this handler
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> CompletableFuture<T> stepAsync(
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            DurableResultDecoder<T> resultDecoder,
            DurableStepOptions options) {
        return stepAsync(name, run, toState, resultDecoder, options, continuationExecutor);
    }

    /**
     * Does a piece of work that ends later, with a decoder of yours, started on a pool of yours.
     *
     * <pre>{@code
     * ExecutorService pool = Executors.newFixedThreadPool(4);
     * DurableResultDecoder<Integer> number =
     *         bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
     * AsyncWorkflowHandler weigh = ctx -> ctx.stepAsync("weigh:v1",
     *                 () -> CompletableFuture.completedFuture(1200), "weighed", number,
     *                 DurableStepOptions.defaults(), pool)
     *         .thenApply(Outcomes::complete);
     * }</pre>
     *
     * @param <T> the class of the result
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result; it is not called when
     *     the result is stored already
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @param options how long to hold the Flow
     * @param closureExecutor where {@code run} is called. It must hand the work to another thread.
     *     It is not closed
     * @return a future with the result. It fails with the exceptions that {@link #step(String,
     *     Callable, String, Class)} throws. Do not cancel it or give it a time limit: then nobody
     *     knows whether the step was stored, and the Flow is lost for this handler
     * @throws IllegalStateException if another step or {@code advance} of this handler still runs
     */
    public <T> CompletableFuture<T> stepAsync(
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            DurableResultDecoder<T> resultDecoder,
            DurableStepOptions options,
            Executor closureExecutor) {
        return mutateAsync(
                () ->
                        retainResultAsync(
                                client.durableSteps()
                                        .stepAsyncWithLeaseListener(
                                                claim(),
                                                name,
                                                run,
                                                toState,
                                                options,
                                                closureExecutor,
                                                resultDecoder,
                                                onLeaseChange),
                                options));
    }

    /**
     * Reads what the children of this Flow brought back. Use it in the handler of the state that
     * follows {@link Outcomes#waitForChildren(List, String, String, String)}.
     *
     * <pre>{@code
     * WorkflowHandler packed = ctx -> {
     *     List<?> parcels = ctx.childResults(null).children().stream().map(ChildResult::result).toList();
     *     return Outcomes.complete(parcels);
     * };
     * }</pre>
     *
     * @param groupId the name of the group; {@code null} means {@code default}
     * @return the children, ordered by id, with their results and errors
     * @throws FerricStoreException if this Flow has no such group
     */
    public ChildGroupResults childResults(String groupId) {
        ClaimedItem current = claim();
        String group = groupId == null || groupId.isEmpty() ? "default" : groupId;
        ChildGroupResults results =
                client.childResults(current.id(), current.partitionKey(), group);
        if (results == null) {
            throw new FerricStoreException("Flow " + current.id() + " has no child group " + group);
        }
        return results;
    }

    /**
     * Reads a named value of the Flow, such as one a signal left with it. It is read as it was when
     * the worker claimed the Flow.
     *
     * <pre>{@code
     * WorkflowHandler afterPayment = ctx ->
     *         Outcomes.transition("packing", Map.of("receipt", ctx.value("receipt")));
     * }</pre>
     *
     * @param name the name it was stored with
     * @return the value, decoded, or {@code null} when there is none
     */
    public Object value(String name) {
        Object direct = job.values().get(name);
        if (direct != null) {
            return direct;
        }
        if (!job.valueRefs().containsKey(name)) {
            return null;
        }
        String reference = DurableSteps.reference(job.valueRefs().get(name));
        return client.valueMGet(java.util.List.of(reference)).stream().findFirst().orElse(null);
    }

    private static void ignoreLeaseChange(long ignored) {}

    private ClaimedItem retain(ClaimedItem refreshed, DurableStepOptions options) {
        onLeaseChange.accept(options.leaseMs());
        claim.set(refreshed);
        return refreshed;
    }

    private <T> T retainResult(DurableStepResult<T> result, DurableStepOptions options) {
        retain(result.job(), options);
        return result.result();
    }

    private <T> CompletableFuture<T> retainResultAsync(
            CompletableFuture<DurableStepResult<T>> source, DurableStepOptions options) {
        return AsyncFutures.map(source, result -> retainResult(result, options));
    }

    private <T> T mutate(Callable<T> action) {
        beginMutation();
        try {
            return action.call();
        } catch (RuntimeException | Error failure) {
            rememberUnknown(failure);
            throw failure;
        } catch (Exception failure) {
            throw new FerricStoreException("durable workflow mutation failed", failure);
        } finally {
            mutationState.compareAndSet(MUTATION_ACTIVE, MUTATION_IDLE);
        }
    }

    private <T> CompletableFuture<T> mutateAsync(Supplier<CompletableFuture<T>> action) {
        beginMutation();
        CompletableFuture<T> source;
        try {
            source = java.util.Objects.requireNonNull(action.get(), "mutation future");
        } catch (RuntimeException | Error failure) {
            mutationState.compareAndSet(MUTATION_ACTIVE, MUTATION_IDLE);
            throw failure;
        }
        ContextMutationFuture<T> exposed = new ContextMutationFuture<>(source);
        activeMutation.set(exposed);
        if (invalidClaimFailure.get() != null) {
            exposed.cancel(false);
        }
        source.whenComplete(
                (value, failure) -> {
                    Runnable completion = () -> exposed.completeFromSource(value, failure);
                    AsyncFutures.dispatchCompletion(continuationExecutor, completion);
                });
        return exposed;
    }

    private void rememberUnknown(Throwable failure) {
        Throwable current = failure;
        java.util.Set<Throwable> seen =
                java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        while (current != null && seen.add(current)) {
            if (current instanceof DurableMutationOutcomeUnknownException unknown) {
                invalidClaimFailure.compareAndSet(null, unknown);
                return;
            }
            current = current.getCause();
        }
    }

    private void beginMutation() {
        DurableMutationOutcomeUnknownException invalid = invalidClaimFailure.get();
        if (invalid != null) {
            throw invalid;
        }
        if (!mutationState.compareAndSet(MUTATION_IDLE, MUTATION_ACTIVE)) {
            if (mutationState.get() == MUTATION_FINALIZING) {
                throw new IllegalStateException("workflow handler has already returned");
            }
            throw new IllegalStateException(
                    "another durable workflow mutation is already in progress");
        }
    }

    private DurableMutationOutcomeUnknownException invalidateClaim(Throwable cause) {
        DurableMutationOutcomeUnknownException failure = invalidClaimFailure.get();
        if (failure == null) {
            DurableMutationOutcomeUnknownException candidate =
                    new DurableMutationOutcomeUnknownException(
                            "cancelled durable workflow mutation", cause);
            if (invalidClaimFailure.compareAndSet(null, candidate)) {
                failure = candidate;
            } else {
                failure = invalidClaimFailure.get();
            }
        }
        return failure;
    }

    private final class ContextMutationFuture<T> extends CompletableFuture<T> {
        private final CompletableFuture<T> source;
        private final AtomicBoolean settled = new AtomicBoolean();

        private ContextMutationFuture(CompletableFuture<T> source) {
            this.source = source;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            if (!settled.compareAndSet(false, true)) {
                return false;
            }
            invalidateClaim(
                    new java.util.concurrent.CancellationException(
                            "durable workflow mutation was cancelled"));
            releaseMutation();
            boolean accepted = super.cancel(mayInterruptIfRunning);
            source.cancel(mayInterruptIfRunning);
            return accepted;
        }

        @Override
        public boolean complete(T value) {
            return completeRecoveryRequired(
                    new IllegalStateException(
                            "a durable workflow mutation future cannot be completed externally"));
        }

        @Override
        public boolean completeExceptionally(Throwable failure) {
            return completeExternalFailure(
                    java.util.Objects.requireNonNull(failure, "failure"), true);
        }

        @Override
        public CompletableFuture<T> orTimeout(long timeout, TimeUnit unit) {
            java.util.Objects.requireNonNull(unit, "unit");
            if (!isDone()) {
                delayedExecutor(timeout, unit)
                        .execute(
                                () ->
                                        completeExternalFailure(
                                                new TimeoutException(
                                                        "durable workflow mutation timed out"),
                                                true));
            }
            return this;
        }

        @Override
        public CompletableFuture<T> completeOnTimeout(T value, long timeout, TimeUnit unit) {
            java.util.Objects.requireNonNull(unit, "unit");
            if (!isDone()) {
                delayedExecutor(timeout, unit)
                        .execute(
                                () ->
                                        completeRecoveryRequired(
                                                new TimeoutException(
                                                        "a timeout fallback cannot replace a durable result")));
            }
            return this;
        }

        @Override
        public CompletableFuture<T> completeAsync(Supplier<? extends T> supplier) {
            throw unsupportedExternalCompletion();
        }

        @Override
        public CompletableFuture<T> completeAsync(
                Supplier<? extends T> supplier, Executor executor) {
            throw unsupportedExternalCompletion();
        }

        @Override
        public void obtrudeValue(T value) {
            throw unsupportedExternalCompletion();
        }

        @Override
        public void obtrudeException(Throwable failure) {
            throw unsupportedExternalCompletion();
        }

        private void completeFromSource(T value, Throwable failure) {
            if (!settled.compareAndSet(false, true)) {
                return;
            }
            Throwable completionFailure = failure == null ? null : AsyncFutures.unwrap(failure);
            if (completionFailure instanceof java.util.concurrent.CancellationException) {
                completionFailure = invalidateClaim(completionFailure);
            } else if (completionFailure != null) {
                rememberUnknown(completionFailure);
            }
            releaseMutation();
            if (completionFailure == null) {
                super.complete(value);
            } else {
                super.completeExceptionally(completionFailure);
            }
        }

        private void abandon(DurableMutationOutcomeUnknownException failure) {
            if (!settled.compareAndSet(false, true)) {
                return;
            }
            releaseMutation();
            source.cancel(false);
            super.completeExceptionally(failure);
        }

        private boolean completeRecoveryRequired(Throwable cause) {
            return completeExternalFailure(cause, false);
        }

        private boolean completeExternalFailure(Throwable failure, boolean exposeOriginal) {
            if (!settled.compareAndSet(false, true)) {
                return false;
            }
            DurableMutationOutcomeUnknownException unknown = invalidateClaim(failure);
            releaseMutation();
            source.cancel(false);
            super.completeExceptionally(exposeOriginal ? failure : unknown);
            return true;
        }

        private void releaseMutation() {
            activeMutation.compareAndSet(this, null);
            mutationState.compareAndSet(MUTATION_ACTIVE, MUTATION_IDLE);
        }

        private UnsupportedOperationException unsupportedExternalCompletion() {
            return new UnsupportedOperationException(
                    "durable workflow mutation futures cannot be completed externally");
        }
    }
}
