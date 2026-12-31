package com.ferricstore;

import java.time.Duration;

/**
 * A workflow worker that keeps running: it holds the threads between rounds and knows which Flows
 * it has, so it can stop cleanly. Open it with {@link WorkflowWorker#openSession()}.
 *
 * <pre>{@code
 * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
 * order.state("paid", ctx -> Outcomes.complete("shipped"));
 * WorkflowWorkerSession session = order.worker("shipper-1", null).blockMs(5_000).openSession();
 * Runtime.getRuntime().addShutdownHook(new Thread(() -> session.drain()));
 * while (running()) {
 *     session.runOnce();
 * }
 * session.close();
 * }</pre>
 */
public final class WorkflowWorkerSession implements AutoCloseable {
    private final WorkflowWorker worker;
    private final WorkerSessionRuntime runtime;

    WorkflowWorkerSession(WorkflowWorker worker) {
        this.worker = worker;
        this.runtime =
                new WorkerSessionRuntime(
                        worker.openExecutorLease(),
                        worker.holdFlows(),
                        worker.client(),
                        worker.onLoginExpiringCallback(),
                        worker.workerPoolOptions(),
                        worker.workerName());
    }

    /**
     * Whether this session has stopped claiming new Flows because {@link #drain()} was called or
     * automatic temporary-login self-renewal reached its maximum lifetime or was revoked.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * try (WorkflowWorkerSession session = order.worker("shipper-1", null).openSession()) {
     *     while (running() && !session.isDraining()) {
     *         session.runOnce();
     *     }
     * }
     * }</pre>
     *
     * @return {@code true} when the session is draining and will not claim further Flows
     */
    public boolean isDraining() {
        return runtime.isDraining();
    }

    /**
     * Goes through the worker's states once and handles the Flows that are ready, up to 100 for
     * each state. When nothing is due it returns at once, so pause before you call it again.
     *
     * @return how many Flows were handled
     * @throws IllegalStateException if the session is closed, or another thread is in this method
     * @throws StaleLeaseException if a step took longer than the lease and another worker has the
     *     Flow
     * @throws FerricStoreException if the server could not be asked, or a handler was interrupted.
     *     Pause and call it again, or connect a new client when the connection was lost: a {@link
     *     NativeProtocolException}
     */
    public int runOnce() {
        return runtime.run(
                () ->
                        worker.runOnce(
                                runtime.executorLease(), runtime.flows(), runtime.poolHeartbeat()));
    }

    /**
     * Stops the worker and hands its Flows back, giving running handlers 25 seconds. See {@link
     * #drain(Duration, String)}.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorkerSession session = order.worker("shipper-1", null).blockMs(5_000).openSession();
     * session.runOnce();
     * session.drain();
     * }</pre>
     *
     * @return how many Flows were handed back, and whether handlers were interrupted
     * @throws FerricStoreException if a Flow could not be handed back
     */
    public WorkerDrainResult drain() {
        return drain(WorkerSessionRuntime.DEFAULT_DRAIN_TIMEOUT);
    }

    /**
     * Stops the worker and hands its Flows back, giving running handlers as long as you say. See
     * {@link #drain(Duration, String)}.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorkerSession session = order.worker("shipper-1", null).blockMs(5_000).openSession();
     * session.drain(Duration.ofSeconds(5));
     * }</pre>
     *
     * @param timeout how long running handlers may take to finish
     * @return how many Flows were handed back, and whether handlers were interrupted
     * @throws FerricStoreException if a Flow could not be handed back
     */
    public WorkerDrainResult drain(Duration timeout) {
        return drain(timeout, WorkerSessionRuntime.DEFAULT_DRAIN_REASON);
    }

    /**
     * Stops the worker and hands its Flows back at once, so other workers go on without waiting for
     * a lease to end. No failed try is counted.
     *
     * <p>Nothing more is claimed. Flows that no handler has started are handed back at once, and
     * running handlers may finish. When the time is up, handlers that still run are interrupted and
     * their Flows handed back too; what such a handler returns later is ignored.
     *
     * <p>Handing back needs ferricstore2 0.2.11 or newer. On an older server or on FerricStore
     * (Elixir) use {@link #close(Duration)}: a Flow that is left over then comes back when its
     * lease ends.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorkerSession session = order.worker("shipper-1", null).blockMs(5_000).openSession();
     * session.drain(Duration.ofSeconds(20), "deploy 42");
     * }</pre>
     *
     * @param timeout how long running handlers may take to finish; keep it below the time your
     *     platform gives a process to stop
     * @param reason why, kept in the history of each Flow, 1 to 64 bytes
     * @return how many Flows were handed back, and whether handlers were interrupted
     * @throws FerricStoreException if a Flow could not be handed back
     * @throws IllegalStateException if a handler of this session calls it
     */
    public WorkerDrainResult drain(Duration timeout, String reason) {
        return runtime.drain(timeout, reason);
    }

    /**
     * Stops the worker and waits for running handlers. It hands nothing back: what is left over
     * comes back when its lease ends.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorkerSession session = order.worker("shipper-1", null).blockMs(5_000).openSession();
     * boolean allDone = session.close(Duration.ofSeconds(10));
     * }</pre>
     *
     * @param timeout how long to wait
     * @return {@code true} if every handler ended in time; otherwise those that still ran were
     *     interrupted
     */
    public boolean close(Duration timeout) {
        return runtime.close(timeout);
    }

    /**
     * Stops the worker and waits up to 30 seconds for running handlers. It hands nothing back;
     * {@link #drain()} does.
     */
    @Override
    public void close() {
        runtime.close();
    }
}
