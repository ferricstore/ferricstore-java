package com.ferricstore;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

final class WorkerSessionRuntime implements AutoCloseable {
    static final Duration DEFAULT_CLOSE_TIMEOUT = Duration.ofSeconds(30);

    static final Duration DEFAULT_DRAIN_TIMEOUT = Duration.ofSeconds(25);
    static final String DEFAULT_DRAIN_REASON = "drain";

    private final WorkerExecutorLease executorLease;
    private final HeldFlows flows;
    private final LoginRenewal loginRenewal;
    private final WorkerPoolHeartbeat poolHeartbeat;
    private final ReentrantLock stateLock = new ReentrantLock();
    private final Condition idle = stateLock.newCondition();
    private State state = State.OPEN;
    private Thread activeCaller;
    private boolean drained = true;

    @SuppressWarnings("PMD.UseTryWithResources")
    WorkerSessionRuntime(
            WorkerExecutorLease executorLease,
            HeldFlows flows,
            FerricStoreClient client,
            Consumer<LoginExpiringEvent> onLoginExpiring,
            WorkerPoolOptions workerPool,
            String defaultWorkerPrefix) {
        this.executorLease = executorLease;
        this.flows = flows;
        WorkerPoolHeartbeat startedHeartbeat = null;
        boolean ready = false;
        try {
            if (workerPool != null) {
                startedHeartbeat =
                        WorkerPoolHeartbeat.start(client, workerPool, defaultWorkerPrefix, null);
            }
            this.poolHeartbeat = startedHeartbeat;
            this.loginRenewal =
                    LoginRenewal.start(client, onLoginExpiring, this::onLoginExpiryDrain);
            this.flows.attachLoginRenewal(this.loginRenewal);
            ready = true;
        } finally {
            if (!ready) {
                if (startedHeartbeat != null) {
                    startedHeartbeat.close();
                }
                executorLease.close();
            }
        }
    }

    WorkerPoolHeartbeat poolHeartbeat() {
        return poolHeartbeat;
    }

    boolean isDraining() {
        return flows.draining();
    }

    private void onLoginExpiryDrain(String reason) {
        flows.beginLoginExpiryDrain(LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED.equals(reason));
    }

    WorkerExecutorLease executorLease() {
        return executorLease;
    }

    HeldFlows flows() {
        return flows;
    }

    <T> T run(Supplier<T> poll) {
        Objects.requireNonNull(poll, "poll cannot be null");
        stateLock.lock();
        try {
            if (state == State.RUNNING) {
                throw new IllegalStateException("worker session poll is already running");
            }
            if (state != State.OPEN) {
                throw new IllegalStateException("worker session is closed");
            }
            state = State.RUNNING;
            activeCaller = Thread.currentThread();
        } finally {
            stateLock.unlock();
        }

        try {
            return poll.get();
        } finally {
            flows.endPoll();
            finishPoll();
        }
    }

    WorkerDrainResult drain(Duration timeout, String reason) {
        long startedAt = System.nanoTime();
        long timeoutNanos = timeoutNanos(timeout);
        Objects.requireNonNull(reason, "reason cannot be null");
        FlowReleases.requireReason(reason);
        if (flows.handledBy(Thread.currentThread())) {
            throw new IllegalStateException("cannot drain a worker session from its handler");
        }
        // An interrupted thread cannot send the releases, so the interrupt waits.
        boolean interrupted = Thread.interrupted();
        try {
            CloseAction action = beginClosing();
            if (action != CloseAction.IDLE) {
                flows.beginDrain(reason);
                if (action == CloseAction.WAIT && !interrupted) {
                    interrupted = awaitIdle(timeoutNanos - (System.nanoTime() - startedAt));
                }
                endDrain();
            }
            return flows.drained();
        } finally {
            closePoolHeartbeat();
            closeLoginRenewal();
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    boolean close(Duration timeout) {
        long remainingNanos = timeoutNanos(timeout);
        try {
            stateLock.lock();
            try {
                if (state == State.CLOSED) {
                    return drained;
                }
                if (state == State.OPEN) {
                    state = State.CLOSED;
                    executorLease.close();
                    return true;
                }
                if (Objects.equals(activeCaller, Thread.currentThread())) {
                    throw new IllegalStateException(
                            "cannot close a worker session from its active poll thread");
                }
                state = State.CLOSING;
                while (state != State.CLOSED) {
                    if (remainingNanos <= 0) {
                        drained = false;
                        state = State.CLOSED;
                        executorLease.cancelActive();
                        idle.signalAll();
                        return false;
                    }
                    try {
                        remainingNanos = idle.awaitNanos(remainingNanos);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        drained = false;
                        state = State.CLOSED;
                        executorLease.cancelActive();
                        idle.signalAll();
                        throw new FerricStoreException(
                                "interrupted while closing worker session", e);
                    }
                }
                return drained;
            } finally {
                stateLock.unlock();
            }
        } finally {
            closePoolHeartbeat();
            closeLoginRenewal();
        }
    }

    private void closePoolHeartbeat() {
        if (poolHeartbeat != null) {
            poolHeartbeat.close();
        }
    }

    private void closeLoginRenewal() {
        loginRenewal.close();
    }

    @Override
    public void close() {
        close(DEFAULT_CLOSE_TIMEOUT);
    }

    private void finishPoll() {
        stateLock.lock();
        try {
            activeCaller = null;
            if (state == State.RUNNING) {
                state = State.OPEN;
                return;
            }
            state = State.CLOSED;
            executorLease.close();
            idle.signalAll();
        } finally {
            stateLock.unlock();
        }
    }

    /** Stops further polls; {@code IDLE} when none is running and cleanly closed. */
    private CloseAction beginClosing() {
        stateLock.lock();
        try {
            if (state == State.OPEN) {
                state = State.CLOSED;
                executorLease.close();
                return CloseAction.IDLE;
            }
            if (Objects.equals(activeCaller, Thread.currentThread())) {
                throw new IllegalStateException(
                        "cannot drain a worker session from its active poll thread");
            }
            if (state == State.CLOSED) {
                return drained ? CloseAction.IDLE : CloseAction.EXPIRE;
            }
            state = State.CLOSING;
            return CloseAction.WAIT;
        } finally {
            stateLock.unlock();
        }
    }

    /** Waits for the poll to end; {@code true} when interrupted meanwhile. */
    private boolean awaitIdle(long nanos) {
        long remainingNanos = nanos;
        stateLock.lock();
        try {
            while (state != State.CLOSED && remainingNanos > 0) {
                remainingNanos = idle.awaitNanos(remainingNanos);
            }
            return false;
        } catch (InterruptedException stopped) {
            return true;
        } finally {
            stateLock.unlock();
        }
    }

    /** Gives up on a poll that has not ended. It closes the executor once it does. */
    private void endDrain() {
        List<ClaimedItem> running;
        stateLock.lock();
        try {
            if (state == State.CLOSED && drained) {
                return;
            }
            running = flows.beginExpire();
            if (state != State.CLOSED) {
                drained = false;
                state = State.CLOSED;
                idle.signalAll();
            }
        } finally {
            stateLock.unlock();
        }
        flows.finishExpire(running);
    }

    private static long timeoutNanos(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout cannot be null");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout cannot be negative");
        }
        return durationToNanos(timeout);
    }

    private static long durationToNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException ignored) {
            return Long.MAX_VALUE;
        }
    }

    private enum CloseAction {
        IDLE,
        WAIT,
        EXPIRE
    }

    private enum State {
        OPEN,
        RUNNING,
        CLOSING,
        CLOSED
    }
}
