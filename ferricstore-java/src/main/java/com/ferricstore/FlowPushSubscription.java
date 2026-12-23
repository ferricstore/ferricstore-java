package com.ferricstore;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Receives leased job batches pushed by the server as credits allow (ADR-037).
 *
 * <p>A subscription is pinned to one native connection. Batches already received are drained by
 * {@link #nextBatch()} before any close or terminal error is surfaced. Complete, retry, or fail
 * leased jobs through {@link FerricStoreClient} as usual, and call {@link #grantCredits(int)} to
 * replenish capacity.
 */
public final class FlowPushSubscription implements AutoCloseable {
    private final NativeExecutor executor;
    private final long id;
    private final long laneId;
    private final NativeCompactClaimLayout layout;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition ready = lock.newCondition();
    private final Deque<List<ClaimedItem>> batches = new ArrayDeque<>();
    private boolean ended;
    private RuntimeException terminalError;

    FlowPushSubscription(
            NativeExecutor executor, long id, long laneId, NativeCompactClaimLayout layout) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.id = id;
        this.laneId = laneId;
        this.layout = Objects.requireNonNull(layout, "layout");
    }

    /** Returns the connection-local subscription identifier. */
    public long id() {
        return id;
    }

    NativeCompactClaimLayout layout() {
        return layout;
    }

    /**
     * Waits until the next pushed batch arrives or the subscription ends.
     *
     * @throws FlowPushClosedException once closed and all buffered batches have been returned
     * @throws NativeServerException when the server ended the subscription with an error status, or
     *     the exception of its own type, such as {@link OverloadedException}, with it as cause
     * @throws NativeProtocolException when the underlying connection closed or failed
     */
    public List<ClaimedItem> nextBatch() {
        lock.lock();
        try {
            while (true) {
                List<ClaimedItem> next = batches.pollFirst();
                if (next != null) {
                    return next;
                }
                if (ended) {
                    throw terminalError;
                }
                ready.await();
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new NativeProtocolException("flow push wait was interrupted", error);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Waits up to {@code timeout} for the next pushed batch, returning {@code null} on timeout.
     *
     * @throws FlowPushClosedException once closed and all buffered batches have been returned
     * @throws NativeServerException when the server ended the subscription with an error status, or
     *     the exception of its own type, such as {@link OverloadedException}, with it as cause
     * @throws NativeProtocolException when the underlying connection closed or failed
     */
    public List<ClaimedItem> nextBatch(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }
        long remainingNanos = durationToNanos(timeout);
        lock.lock();
        try {
            while (true) {
                List<ClaimedItem> next = batches.pollFirst();
                if (next != null) {
                    return next;
                }
                if (ended) {
                    throw terminalError;
                }
                if (remainingNanos <= 0L) {
                    return null;
                }
                remainingNanos = ready.awaitNanos(remainingNanos);
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new NativeProtocolException("flow push wait was interrupted", error);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Grants {@code credits} additional jobs to the server without waiting for a reply frame.
     *
     * <p>Passing {@code 0} is a no-op.
     */
    public void grantCredits(int credits) {
        if (credits < 0) {
            throw new IllegalArgumentException("credits must be non-negative");
        }
        if (credits == 0) {
            return;
        }
        RuntimeException failure = endedFailure();
        if (failure != null) {
            throw failure;
        }
        executor.sendPushCredit(id, laneId, credits);
    }

    /**
     * Unsubscribes on the server and closes this subscription. Idempotent.
     *
     * <p>Jobs already leased stay leased until completed or expired; any batches arriving after
     * close are discarded.
     */
    @Override
    public void close() {
        boolean transitioned = end(new FlowPushClosedException("flow push subscription is closed"));
        executor.removePushSubscription(id, this);
        if (transitioned) {
            executor.sendPushUnsubscribeBestEffort(id, laneId);
        }
    }

    void deliver(List<ClaimedItem> jobs) {
        if (jobs.isEmpty()) {
            return;
        }
        lock.lock();
        try {
            if (ended) {
                return;
            }
            batches.addLast(jobs);
            ready.signal();
        } finally {
            lock.unlock();
        }
    }

    boolean end(RuntimeException cause) {
        Objects.requireNonNull(cause, "cause");
        lock.lock();
        try {
            if (ended) {
                return false;
            }
            ended = true;
            terminalError = cause;
            ready.signalAll();
            return true;
        } finally {
            lock.unlock();
        }
    }

    private RuntimeException endedFailure() {
        lock.lock();
        try {
            return ended ? terminalError : null;
        } finally {
            lock.unlock();
        }
    }

    private static long durationToNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException ignored) {
            return TimeUnit.DAYS.toNanos(365L * 100L);
        }
    }
}
