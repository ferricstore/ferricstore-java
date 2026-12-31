package com.ferricstore;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
    private final NativeCompactClaimLayout layout;
    private final int maxBatch;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition ready = lock.newCondition();
    private final Object rotationLock = new Object();
    private final Deque<List<ClaimedItem>> batches = new ArrayDeque<>();
    private final Map<Long, Long> ownedSubscriptions = new LinkedHashMap<>();
    private final AtomicReference<LoginRenewal> loginRenewal = new AtomicReference<>();
    private final AtomicReference<WorkerPoolHeartbeat> poolHeartbeat = new AtomicReference<>();
    private long activeId;
    private long activeLaneId;
    private int availableCredits;
    private ClaimDueOptions currentClaim;
    private boolean ended;
    private RuntimeException terminalError;

    FlowPushSubscription(
            NativeExecutor executor,
            long id,
            long laneId,
            NativeCompactClaimLayout layout,
            ClaimDueOptions claim,
            int initialCredits,
            int maxBatch) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.activeId = id;
        this.activeLaneId = laneId;
        this.layout = Objects.requireNonNull(layout, "layout");
        this.currentClaim = Objects.requireNonNull(claim, "claim");
        this.availableCredits = initialCredits;
        this.maxBatch = maxBatch;
        this.ownedSubscriptions.put(id, laneId);
    }

    /**
     * The number of the currently active subscription on its connection, for your log.
     *
     * @return the number
     */
    public long id() {
        lock.lock();
        try {
            return activeId;
        } finally {
            lock.unlock();
        }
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
        long targetId;
        long targetLaneId;
        lock.lock();
        try {
            if (ended) {
                throw terminalError;
            }
            availableCredits =
                    (int)
                            Math.min(
                                    PushSubscriptionOptions.MAX_CREDITS,
                                    (long) availableCredits + credits);
            targetId = activeId;
            targetLaneId = activeLaneId;
        } finally {
            lock.unlock();
        }
        executor.sendPushCredit(targetId, targetLaneId, credits);
    }

    /**
     * Updates preferred partitions and/or preferred states on this push subscription using
     * make-before-break rotation: subscribes the replacement push stream first, then unsubscribes
     * the previous stream so any Flows already pushed on the old stream stay leased and are still
     * delivered via {@link #nextBatch()}.
     *
     * <pre>{@code
     * ClaimDueOptions wanted = ClaimDueOptions.builder("page", "artist-1")
     *         .state(null)
     *         .partitionKey("ANY")
     *         .build();
     * try (FlowPushSubscription work = client.openPushSubscription(
     *         PushSubscriptionOptions.builder(wanted).build())) {
     *     work.updatePreferences(List.of("book-7"), List.of("draw"));
     * }
     * }</pre>
     *
     * @param preferPartitions new preferred partitions, or {@code null} to keep existing preferred
     *     partitions
     * @param preferStates new preferred states, or {@code null} to keep existing preferred states
     * @throws IllegalArgumentException if preferences are invalid or exceed limits, or if {@code
     *     preferPartitions} is set while a {@link WorkerPoolOptions} pool manages partitions
     * @throws ClaimPreferenceUnsupportedException if the server does not support the requested
     *     preference
     * @throws FlowPushClosedException if the subscription is already closed
     */
    public void updatePreferences(List<String> preferPartitions, List<String> preferStates) {
        if (preferPartitions != null && poolHeartbeat.get() != null) {
            throw new IllegalArgumentException(
                    "cannot set preferPartitions explicitly while workerPool manages partitions");
        }
        rotatePreferences(preferPartitions, preferStates, false);
    }

    void rotatePoolPartitions(List<String> assigned) {
        rotatePreferences(assigned, null, true);
    }

    private void rotatePreferences(
            List<String> nextPartitions, List<String> nextStates, boolean sliceForPool) {
        synchronized (rotationLock) {
            ClaimDueOptions priorClaim;
            long oldId;
            long oldLaneId;
            int credits;
            lock.lock();
            try {
                if (ended) {
                    if (sliceForPool) {
                        return;
                    }
                    throw terminalError;
                }
                priorClaim = currentClaim;
                oldId = activeId;
                oldLaneId = activeLaneId;
                credits = availableCredits;
            } finally {
                lock.unlock();
            }

            List<String> effectiveStates =
                    nextStates != null ? nextStates : priorClaim.preferStates();
            List<String> effectivePartitions;
            if (nextPartitions != null) {
                effectivePartitions =
                        sliceForPool
                                ? WorkerHeartbeats.sliceAssignedPartitions(
                                        nextPartitions, effectiveStates)
                                : nextPartitions;
            } else if (poolHeartbeat.get() != null) {
                effectivePartitions = poolHeartbeat.get().assignedPartitions(effectiveStates);
            } else {
                effectivePartitions = priorClaim.preferPartitions();
            }

            ClaimDueOptions nextClaim =
                    withPreferences(priorClaim, effectivePartitions, effectiveStates);
            if (nextClaim.preferPartitions().equals(priorClaim.preferPartitions())
                    && nextClaim.preferStates().equals(priorClaim.preferStates())) {
                return;
            }

            // Subscribe replacement FIRST before unsubscribing the old subscription.
            NativeExecutor.PushHandle replacement =
                    executor.subscribeReplacementPush(this, nextClaim, credits, maxBatch);
            boolean closedMeanwhile;
            lock.lock();
            try {
                closedMeanwhile = ended;
                if (!closedMeanwhile) {
                    ownedSubscriptions.remove(oldId);
                    ownedSubscriptions.put(replacement.subscriptionId(), replacement.laneId());
                    activeId = replacement.subscriptionId();
                    activeLaneId = replacement.laneId();
                    currentClaim = nextClaim;
                }
            } finally {
                lock.unlock();
            }
            if (closedMeanwhile) {
                try {
                    executor.sendPushUnsubscribeBestEffort(
                            replacement.subscriptionId(), replacement.laneId());
                } finally {
                    executor.removePushSubscription(replacement.subscriptionId(), this);
                }
                return;
            }

            // Unsubscribe the old stream AFTER the new stream is live; keep oldId registered in
            // executor.pushSubscriptions until unsubscribe finishes so in-flight pushed batches are
            // still delivered and never dropped.
            try {
                executor.sendPushUnsubscribeBestEffort(oldId, oldLaneId);
            } finally {
                executor.removePushSubscription(oldId, this);
            }
        }
    }

    /**
     * Ends the subscription. Flows you hold stay yours until you finish them or their lease ends;
     * {@link FerricStoreClient#releaseMany(ReleaseManyOptions)} hands them back at once. If a
     * worker pool was configured, the heartbeat scheduler is stopped and {@code FLOW.WORKER_LEAVE}
     * is sent on a best-effort basis after unsubscribing. Closing twice does no harm.
     */
    @Override
    public void close() {
        List<Map.Entry<Long, Long>> toClose =
                snapshotOwnedAndEnd(
                        new FlowPushClosedException("flow push subscription is closed"));
        for (Map.Entry<Long, Long> entry : toClose) {
            executor.sendPushUnsubscribeBestEffort(entry.getKey(), entry.getValue());
            executor.removePushSubscription(entry.getKey(), this);
        }
        closePoolHeartbeat();
        closeLoginRenewal();
    }

    void attachPoolHeartbeat(WorkerPoolHeartbeat heartbeat) {
        boolean alreadyEnded;
        lock.lock();
        try {
            alreadyEnded = ended;
            if (!alreadyEnded) {
                poolHeartbeat.set(heartbeat);
            }
        } finally {
            lock.unlock();
        }
        if (alreadyEnded) {
            heartbeat.close();
        }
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
        List<Map.Entry<Long, Long>> toClose =
                snapshotOwnedAndEnd(
                        new FlowPushClosedException("flow push subscription draining: " + reason));
        for (Map.Entry<Long, Long> entry : toClose) {
            if (LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED.equals(reason)) {
                executor.sendPushUnsubscribeBestEffort(entry.getKey(), entry.getValue());
            }
            executor.removePushSubscription(entry.getKey(), this);
        }
        closePoolHeartbeat();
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
            availableCredits = Math.max(0, availableCredits - jobs.size());
            batches.addLast(jobs);
            ready.signal();
        } finally {
            lock.unlock();
        }
    }

    void endForSubscriptionId(long subscriptionId, RuntimeException cause) {
        boolean isActive;
        lock.lock();
        try {
            ownedSubscriptions.remove(subscriptionId);
            isActive = subscriptionId == activeId;
        } finally {
            lock.unlock();
        }
        if (isActive) {
            end(cause);
        }
    }

    boolean end(RuntimeException cause) {
        boolean transitioned = endWithoutClosingRenewal(cause);
        if (transitioned) {
            closePoolHeartbeat();
            closeLoginRenewal();
        }
        return transitioned;
    }

    private List<Map.Entry<Long, Long>> snapshotOwnedAndEnd(RuntimeException cause) {
        Objects.requireNonNull(cause, "cause");
        lock.lock();
        try {
            List<Map.Entry<Long, Long>> entries = new ArrayList<>(ownedSubscriptions.entrySet());
            ownedSubscriptions.clear();
            if (!ended) {
                ended = true;
                terminalError = cause;
                ready.signalAll();
            }
            return entries;
        } finally {
            lock.unlock();
        }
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

    private void closePoolHeartbeat() {
        WorkerPoolHeartbeat heartbeat = poolHeartbeat.getAndSet(null);
        if (heartbeat != null) {
            heartbeat.close();
        }
    }

    private void closeLoginRenewal() {
        LoginRenewal renewal = loginRenewal.getAndSet(null);
        if (renewal != null) {
            renewal.close();
        }
    }

    static ClaimDueOptions withPreferences(
            ClaimDueOptions base, List<String> preferPartitions, List<String> preferStates) {
        return new ClaimDueOptions(
                base.type(),
                base.state(),
                base.states(),
                base.worker(),
                base.partitionKey(),
                base.partitionKeys(),
                base.leaseMs(),
                base.limit(),
                base.nowMs(),
                base.blockMs(),
                base.priority(),
                base.reclaimExpired(),
                base.reclaimRatio(),
                base.payload(),
                base.payloadMaxBytes(),
                base.values(),
                base.valueMaxBytes(),
                base.jobOnly(),
                base.includeState(),
                base.includeAttributes(),
                base.forkGroup(),
                base.forkArm(),
                preferPartitions,
                base.preferWindowMs(),
                preferStates);
    }

    private static long durationToNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException ignored) {
            return TimeUnit.DAYS.toNanos(365L * 100L);
        }
    }
}
