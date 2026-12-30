package com.ferricstore;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Work that the server sends to you, so you do not have to ask for it. Use it when every
 * millisecond between creation and start counts; {@link
 * FerricStoreClient#claimJobs(ClaimDueOptions)} with {@code blockMs} is the easier choice
 * otherwise, and works over HTTP too.
 *
 * <p>The server sends a Flow only while you have credits. Grant one more for every Flow you have
 * finished, or it stops sending. The Flows are claimed for you, so finish them within their lease
 * like any other.
 *
 * <p>A subscription lives on one native connection. When that connection is lost, {@link
 * #nextBatch()} throws after the batches that had arrived: open a new one with the same client.
 *
 * <p>Resize photos as they come in, never more than eight at a time:
 *
 * <pre>{@code
 * ClaimDueOptions photos = ClaimDueOptions.builder("resize-photo", "worker-1").build();
 * try (FlowPushSubscription work = client.openPushSubscription(
 *         PushSubscriptionOptions.builder(photos).initialCredits(8).build())) {
 *     while (running()) {
 *         List<ClaimedItem> batch = work.nextBatch(Duration.ofSeconds(5));
 *         if (batch == null) {
 *             continue;
 *         }
 *         client.completeMany(CompleteManyOptions.builder(batch).independent(true).build());
 *         work.grantCredits(batch.size());
 *     }
 * }
 * }</pre>
 */
public final class FlowPushSubscription implements AutoCloseable {
    private final NativeExecutor executor;
    private final long id;
    private final long laneId;
    private final NativeCompactClaimLayout layout;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition ready = lock.newCondition();
    private final Deque<List<ClaimedItem>> batches = new ArrayDeque<>();
    private final AtomicReference<LoginRenewal> loginRenewal = new AtomicReference<>();
    private boolean ended;
    private RuntimeException terminalError;

    FlowPushSubscription(
            NativeExecutor executor, long id, long laneId, NativeCompactClaimLayout layout) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.id = id;
        this.laneId = laneId;
        this.layout = Objects.requireNonNull(layout, "layout");
    }

    /**
     * The number of this subscription on its connection, for your log.
     *
     * @return the number
     */
    public long id() {
        return id;
    }

    NativeCompactClaimLayout layout() {
        return layout;
    }

    /**
     * Waits for the next Flows, for as long as it takes. Use {@link #nextBatch(Duration)} in a
     * worker that must be able to stop.
     *
     * <pre>{@code
     * try (FlowPushSubscription work = client.openPushSubscription(PushSubscriptionOptions.builder(
     *         ClaimDueOptions.builder("resize-photo", "worker-1").build()).build())) {
     *     for (ClaimedItem photo : work.nextBatch()) {
     *         System.out.println("resize " + photo.id());
     *     }
     * }
     * }</pre>
     *
     * @return at least one claimed Flow
     * @throws FlowPushClosedException if the subscription was closed and every batch that had
     *     arrived was handed out
     * @throws NativeServerException if the server ended the subscription; an error with its own
     *     type, such as {@link OverloadedException}, is thrown as that type with this one as its
     *     cause
     * @throws NativeProtocolException if the connection was lost, or this thread was interrupted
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
     * Waits for the next Flows, but not for ever, so a worker can look at other things in between.
     *
     * <pre>{@code
     * try (FlowPushSubscription work = client.openPushSubscription(PushSubscriptionOptions.builder(
     *         ClaimDueOptions.builder("resize-photo", "worker-1").build()).build())) {
     *     List<ClaimedItem> batch = work.nextBatch(Duration.ofSeconds(2));
     *     System.out.println(batch == null ? "nothing to do" : batch.size() + " photos");
     * }
     * }</pre>
     *
     * @param timeout how long to wait; zero only looks whether something has arrived
     * @return the claimed Flows, or {@code null} when none came in time
     * @throws IllegalArgumentException if the timeout is negative
     * @throws FlowPushClosedException if the subscription was closed and every batch that had
     *     arrived was handed out
     * @throws NativeServerException if the server ended the subscription
     * @throws NativeProtocolException if the connection was lost, or this thread was interrupted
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
     * Lets the server send more Flows. Call it when you have finished some, with their number.
     *
     * <pre>{@code
     * try (FlowPushSubscription work = client.openPushSubscription(PushSubscriptionOptions.builder(
     *         ClaimDueOptions.builder("resize-photo", "worker-1").build()).build())) {
     *     List<ClaimedItem> photos = work.nextBatch(Duration.ofSeconds(1));
     *     for (ClaimedItem photo : photos == null ? List.<ClaimedItem>of() : photos) {
     *         client.complete(CompleteOptions.builder(
     *                         photo.id(), photo.leaseToken(), photo.fencingToken())
     *                 .partitionKey(photo.partitionKey())
     *                 .build());
     *         work.grantCredits(1);
     *     }
     * }
     * }</pre>
     *
     * @param credits how many more Flows may come; 0 does nothing
     * @throws IllegalArgumentException if the number is negative
     * @throws FlowPushClosedException if the subscription is closed
     * @throws NativeProtocolException if the connection was lost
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
     * Ends the subscription. Flows you hold stay yours until you finish them or their lease ends;
     * {@link FerricStoreClient#releaseMany(ReleaseManyOptions)} hands them back at once. Closing
     * twice does no harm.
     */
    @Override
    public void close() {
        boolean transitioned = end(new FlowPushClosedException("flow push subscription is closed"));
        executor.removePushSubscription(id, this);
        if (transitioned) {
            executor.sendPushUnsubscribeBestEffort(id, laneId);
        }
        closeLoginRenewal();
    }

    void attachLoginRenewal(
            FerricStoreClient client, Consumer<LoginExpiringEvent> onLoginExpiring) {
        LoginRenewal renewal =
                LoginRenewal.start(client, onLoginExpiring, this::drainForLoginExpiry);
        boolean alreadyEnded;
        lock.lock();
        try {
            alreadyEnded = ended;
            if (!alreadyEnded) {
                loginRenewal.set(renewal);
            }
        } finally {
            lock.unlock();
        }
        if (alreadyEnded) {
            renewal.close();
        }
    }

    private void drainForLoginExpiry(String reason) {
        boolean transitioned =
                endWithoutClosingRenewal(
                        new FlowPushClosedException("flow push subscription draining: " + reason));
        executor.removePushSubscription(id, this);
        if (transitioned && LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED.equals(reason)) {
            executor.sendPushUnsubscribeBestEffort(id, laneId);
        }
    }

    void deliver(List<ClaimedItem> jobs) {
        if (jobs.isEmpty()) {
            return;
        }
        LoginRenewal renewal = loginRenewal.get();
        if (renewal != null) {
            renewal.calibrateFromLeaseToken(jobs.get(0).leaseToken());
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
        boolean transitioned = endWithoutClosingRenewal(cause);
        if (transitioned) {
            closeLoginRenewal();
        }
        return transitioned;
    }

    private boolean endWithoutClosingRenewal(RuntimeException cause) {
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

    private void closeLoginRenewal() {
        LoginRenewal renewal = loginRenewal.getAndSet(null);
        if (renewal != null) {
            renewal.close();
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
