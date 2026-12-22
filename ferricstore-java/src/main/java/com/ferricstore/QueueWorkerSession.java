package com.ferricstore;

import java.time.Duration;

/** A reusable, synchronous queue-worker session with explicit resource ownership. */
public final class QueueWorkerSession implements AutoCloseable {
    private final QueueWorker worker;
    private final QueueHandler handler;
    private final WorkerSessionRuntime runtime;

    QueueWorkerSession(QueueWorker worker, QueueHandler handler) {
        this.worker = worker;
        this.handler = handler;
        this.runtime = new WorkerSessionRuntime(worker.openExecutorLease(), worker.holdFlows());
    }

    /** Claims and handles one batch. Only one call may be active per session. */
    public QueueWorkerResult runOnce() {
        return runtime.run(() -> worker.runOnce(handler, runtime.executorLease(), runtime.flows()));
    }

    /** Drains with 25 seconds for running handlers, and the reason {@code drain}. */
    public WorkerDrainResult drain() {
        return drain(WorkerSessionRuntime.DEFAULT_DRAIN_TIMEOUT);
    }

    /** Drains with the reason {@code drain}. */
    public WorkerDrainResult drain(Duration timeout) {
        return drain(timeout, WorkerSessionRuntime.DEFAULT_DRAIN_REASON);
    }

    /**
     * Closes the session and hands its Flows back with no attempt spent. Needs {@code ferricstore2}
     * 0.2.11 or newer.
     *
     * <p>Nothing more is claimed. Claimed Flows that no handler has started are released at once,
     * and running handlers may finish. When {@code timeout} is up, or this thread is interrupted,
     * the handlers still running are interrupted and their Flows released; what such a handler
     * returns later is ignored.
     *
     * @param reason kept in the history of each released Flow, 1 to 64 bytes
     * @throws FerricStoreException when a release failed, once the drain is done
     */
    public WorkerDrainResult drain(Duration timeout, String reason) {
        return runtime.drain(timeout, reason);
    }

    /**
     * Stops accepting polls and waits up to {@code timeout} for the active poll to finish.
     *
     * @return {@code true} when the active poll drained, or {@code false} after cancellation was
     *     requested at the timeout
     */
    public boolean close(Duration timeout) {
        return runtime.close(timeout);
    }

    @Override
    public void close() {
        runtime.close();
    }
}
