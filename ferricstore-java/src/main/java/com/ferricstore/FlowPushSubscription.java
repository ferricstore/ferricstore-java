package com.ferricstore;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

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
    static final int MAX_DRAINING_SUBSCRIPTIONS = 16;
    static final long DEFAULT_DRAINING_WAIT_TIMEOUT_MS = 30_000L;
    private static final long EXECUTOR_SHUTDOWN_TIMEOUT_MS = 250L;
    private static final long END_CLEANUP_WAIT_MS = 2_000L;
    private static final Logger LOGGER = Logger.getLogger(FlowPushSubscription.class.getName());
    private static final AtomicInteger MAINTENANCE_THREAD_IDS = new AtomicInteger();
    private static final AtomicInteger ROTATION_THREAD_IDS = new AtomicInteger();

    private final NativeExecutor executor;
    private final NativeCompactClaimLayout layout;
    private final int maxBatch;
    private final ReentrantLock stateLock = new ReentrantLock();
    private final Condition ready = stateLock.newCondition();
    private final Condition drainingSlotAvailable = stateLock.newCondition();
    private final Object switchLock = new Object();
    private final Deque<List<ClaimedItem>> batches = new ArrayDeque<>();
    private final Map<Long, SubState> subscriptions = new LinkedHashMap<>();
    private final Map<Long, SubState> draining = new LinkedHashMap<>();
    private final AtomicReference<LoginRenewal> loginRenewal = new AtomicReference<>();
    private final AtomicReference<WorkerPoolHeartbeat> poolHeartbeat = new AtomicReference<>();

    private SubState active;
    private ClaimDueOptions currentClaim;
    private boolean ended;
    private RuntimeException terminalError;
    private int maxDrainingSubscriptions = MAX_DRAINING_SUBSCRIPTIONS;
    private long drainingWaitTimeoutNanos =
            TimeUnit.MILLISECONDS.toNanos(DEFAULT_DRAINING_WAIT_TIMEOUT_MS);
    private ExecutorService maintenanceExecutor;
    private ExecutorService rotationExecutor;
    private List<String> pendingPoolPartitions;
    private boolean poolRotationScheduled;
    private boolean poolRotationFailureLogged;
    private CountDownLatch asyncEndCleanup;

    FlowPushSubscription(
            NativeExecutor executor,
            long id,
            long laneId,
            NativeCompactClaimLayout layout,
            ClaimDueOptions claim,
            int initialCredits,
            int maxBatch) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.layout = Objects.requireNonNull(layout, "layout");
        this.currentClaim = Objects.requireNonNull(claim, "claim");
        this.maxBatch = maxBatch;
        this.active = new SubState(id, laneId, true, initialCredits);
        this.subscriptions.put(id, this.active);
    }

    /**
     * The number of the currently active subscription on its connection, for your log.
     *
     * @return the number
     */
    public long id() {
        stateLock.lock();
        try {
            return active.id;
        } finally {
            stateLock.unlock();
        }
    }

    NativeCompactClaimLayout layout() {
        return layout;
    }

    void setMaxDrainingForTesting(int maxDraining) {
        if (maxDraining < 0) {
            throw new IllegalArgumentException("maxDraining must be non-negative");
        }
        stateLock.lock();
        try {
            this.maxDrainingSubscriptions = maxDraining;
            drainingSlotAvailable.signalAll();
        } finally {
            stateLock.unlock();
        }
    }

    void setDrainingWaitTimeoutForTesting(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        stateLock.lock();
        try {
            this.drainingWaitTimeoutNanos = durationToNanos(timeout);
        } finally {
            stateLock.unlock();
        }
    }

    int drainingCountForTesting() {
        stateLock.lock();
        try {
            return draining.size();
        } finally {
            stateLock.unlock();
        }
    }

    long creditsForTesting(long subscriptionId) {
        stateLock.lock();
        try {
            SubState sub = subscriptions.get(subscriptionId);
            return sub == null ? 0L : sub.credits;
        } finally {
            stateLock.unlock();
        }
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
        stateLock.lock();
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
            stateLock.unlock();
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
        stateLock.lock();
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
            stateLock.unlock();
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
        grantCreditsInternal(credits, true);
    }

    /**
     * Updates preferred partitions and/or preferred states on this push subscription without
     * leaking leased Flows: subscribes the replacement stream with zero initial credits, routes all
     * subsequent {@link #grantCredits(int)} calls to the replacement stream, and keeps the previous
     * stream open until its remaining credits are consumed before unsubscribing it.
     *
     * <p>Preferences are advisory: until the previous stream's remaining credits are consumed, up
     * to that many Flows may still arrive under the previous preference.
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

    void schedulePoolPartitionRotation(List<String> assigned) {
        Objects.requireNonNull(assigned, "assigned");
        ExecutorService target;
        stateLock.lock();
        try {
            if (ended) {
                return;
            }
            List<String> snapshot = List.copyOf(assigned);
            if (poolRotationScheduled) {
                pendingPoolPartitions = snapshot;
                return;
            }
            ClaimDueOptions nextClaim = buildNextClaim(currentClaim, snapshot, null, true);
            if (samePreferences(nextClaim, currentClaim)) {
                poolRotationFailureLogged = false;
                return;
            }
            pendingPoolPartitions = snapshot;
            poolRotationScheduled = true;
            if (rotationExecutor == null) {
                rotationExecutor =
                        newSingleDaemonExecutor(
                                "ferricstore-push-rotation-"
                                        + ROTATION_THREAD_IDS.incrementAndGet());
            }
            target = rotationExecutor;
        } finally {
            stateLock.unlock();
        }
        try {
            target.execute(this::drainPendingPoolRotations);
        } catch (RejectedExecutionException ignored) {
            stateLock.lock();
            try {
                poolRotationScheduled = false;
                pendingPoolPartitions = null;
            } finally {
                stateLock.unlock();
            }
        }
    }

    private void drainPendingPoolRotations() {
        while (true) {
            List<String> nextAssigned;
            stateLock.lock();
            try {
                if (ended || pendingPoolPartitions == null) {
                    poolRotationScheduled = false;
                    pendingPoolPartitions = null;
                    return;
                }
                nextAssigned = pendingPoolPartitions;
                pendingPoolPartitions = null;
            } finally {
                stateLock.unlock();
            }
            RotationOutcome outcome;
            try {
                outcome = rotatePreferences(nextAssigned, null, true);
            } catch (RuntimeException failure) {
                logPoolRotationFailureOnce(failureReason(failure), failure);
                outcome = RotationOutcome.FAILED;
            }
            if (outcome == RotationOutcome.FAILED || outcome == RotationOutcome.STOPPED) {
                stateLock.lock();
                try {
                    poolRotationScheduled = false;
                    pendingPoolPartitions = null;
                } finally {
                    stateLock.unlock();
                }
                return;
            }
        }
    }

    private RotationOutcome rotatePreferences(
            List<String> nextPartitions, List<String> nextStates, boolean sliceForPool) {
        synchronized (switchLock) {
            ClaimDueOptions priorClaim;
            long waitTimeoutNanos;
            stateLock.lock();
            try {
                if (ended) {
                    if (sliceForPool) {
                        return RotationOutcome.STOPPED;
                    }
                    throw terminalError;
                }
                priorClaim = currentClaim;
                waitTimeoutNanos = drainingWaitTimeoutNanos;
            } finally {
                stateLock.unlock();
            }

            ClaimDueOptions nextClaim =
                    buildNextClaim(priorClaim, nextPartitions, nextStates, sliceForPool);
            if (samePreferences(nextClaim, priorClaim)) {
                if (sliceForPool) {
                    clearPoolRotationFailureLogged();
                }
                return RotationOutcome.UNCHANGED;
            }

            RotationOutcome capacityOutcome = awaitDrainingCapacity(waitTimeoutNanos, sliceForPool);
            if (capacityOutcome != RotationOutcome.APPLIED) {
                return capacityOutcome;
            }

            nextClaim =
                    recomputeClaimAfterWait(priorClaim, nextPartitions, nextStates, sliceForPool);
            if (nextClaim == null) {
                return RotationOutcome.STOPPED;
            }
            if (samePreferences(nextClaim, currentClaimSnapshot())) {
                if (sliceForPool) {
                    clearPoolRotationFailureLogged();
                }
                return RotationOutcome.UNCHANGED;
            }

            // Subscribe replacement with initialCredits = 0 so the previous subscription can
            // finish draining its remaining credits without double-leasing or dropping Flows.
            NativeExecutor.PushHandle replacement =
                    executor.subscribeReplacementPush(this, nextClaim, 0, maxBatch);
            return installReplacement(replacement, nextClaim, sliceForPool);
        }
    }

    private ClaimDueOptions recomputeClaimAfterWait(
            ClaimDueOptions priorClaim,
            List<String> nextPartitions,
            List<String> nextStates,
            boolean sliceForPool) {
        ClaimDueOptions latestPrior = priorClaim;
        List<String> effectivePartitions = nextPartitions;
        if (sliceForPool) {
            stateLock.lock();
            try {
                if (ended) {
                    return null;
                }
                if (pendingPoolPartitions != null) {
                    effectivePartitions = pendingPoolPartitions;
                    pendingPoolPartitions = null;
                }
                latestPrior = currentClaim;
            } finally {
                stateLock.unlock();
            }
        }
        return buildNextClaim(latestPrior, effectivePartitions, nextStates, sliceForPool);
    }

    private ClaimDueOptions currentClaimSnapshot() {
        stateLock.lock();
        try {
            return currentClaim;
        } finally {
            stateLock.unlock();
        }
    }

    private RotationOutcome installReplacement(
            NativeExecutor.PushHandle replacement,
            ClaimDueOptions nextClaim,
            boolean sliceForPool) {
        SubState unsubscribeOldNow = null;
        RuntimeException replacementClosedCause = null;
        boolean closedMeanwhile;
        stateLock.lock();
        try {
            SubState newSub = subscriptions.get(replacement.subscriptionId());
            closedMeanwhile = ended;
            if (!closedMeanwhile) {
                if (newSub == null || newSub.closedByServer) {
                    replacementClosedCause =
                            newSub != null && newSub.closeCause != null
                                    ? newSub.closeCause
                                    : new FlowPushClosedException(
                                            "replacement push subscription was closed by server");
                } else {
                    unsubscribeOldNow = promoteReplacementLocked(newSub, nextClaim, sliceForPool);
                }
            }
        } finally {
            stateLock.unlock();
        }
        if (closedMeanwhile) {
            unsubscribeAndRemove(
                    new SubState(replacement.subscriptionId(), replacement.laneId(), false, 0),
                    false);
            return RotationOutcome.STOPPED;
        }
        if (replacementClosedCause != null) {
            end(replacementClosedCause);
            if (sliceForPool) {
                return RotationOutcome.STOPPED;
            }
            throw replacementClosedCause;
        }
        if (unsubscribeOldNow != null) {
            unsubscribeAndRemove(unsubscribeOldNow, false);
        }
        return RotationOutcome.APPLIED;
    }

    /** Must be called while holding {@link #stateLock}. */
    private SubState promoteReplacementLocked(
            SubState newSub, ClaimDueOptions nextClaim, boolean sliceForPool) {
        SubState oldSub = active;
        oldSub.active = false;
        newSub.active = true;
        active = newSub;
        currentClaim = nextClaim;
        if (sliceForPool || poolHeartbeat.get() != null) {
            poolRotationFailureLogged = false;
        }
        if (!oldSub.closedByServer && !oldSub.unsubscribing) {
            if (oldSub.inFlightGrants == 0 && oldSub.credits <= 0L) {
                oldSub.unsubscribing = true;
                return oldSub;
            }
            draining.put(oldSub.id, oldSub);
        }
        return null;
    }

    private RotationOutcome awaitDrainingCapacity(long waitTimeoutNanos, boolean sliceForPool) {
        long remainingNanos = waitTimeoutNanos;
        boolean timedOut = false;
        InterruptedException interrupted = null;
        stateLock.lock();
        try {
            while (true) {
                if (ended) {
                    if (sliceForPool) {
                        return RotationOutcome.STOPPED;
                    }
                    throw terminalError;
                }
                boolean needsDrainingSlot = active.credits > 0L || active.inFlightGrants > 0;
                if (!needsDrainingSlot || draining.size() < maxDrainingSubscriptions) {
                    return RotationOutcome.APPLIED;
                }
                if (remainingNanos <= 0L) {
                    if (sliceForPool) {
                        timedOut = true;
                        break;
                    }
                    throw new NativeProtocolException(
                            "timed out waiting for a draining push subscription slot");
                }
                try {
                    remainingNanos = drainingSlotAvailable.awaitNanos(remainingNanos);
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    if (sliceForPool) {
                        interrupted = error;
                        break;
                    }
                    throw new NativeProtocolException(
                            "interrupted waiting for a draining push subscription slot", error);
                }
            }
        } finally {
            stateLock.unlock();
        }
        if (timedOut) {
            logPoolRotationFailureOnce(
                    "timed out waiting for a draining push subscription slot", null);
            return RotationOutcome.FAILED;
        }
        logPoolRotationFailureOnce(
                "interrupted waiting for a draining push subscription slot", interrupted);
        return RotationOutcome.FAILED;
    }

    private void clearPoolRotationFailureLogged() {
        stateLock.lock();
        try {
            poolRotationFailureLogged = false;
        } finally {
            stateLock.unlock();
        }
    }

    private void logPoolRotationFailureOnce(String reason, Throwable cause) {
        String fallbackWorker;
        stateLock.lock();
        try {
            if (ended || poolRotationFailureLogged) {
                return;
            }
            poolRotationFailureLogged = true;
            fallbackWorker = currentClaim.worker();
        } finally {
            stateLock.unlock();
        }
        WorkerPoolHeartbeat heartbeat = poolHeartbeat.get();
        String poolName = heartbeat != null ? heartbeat.pool() : "unknown";
        String workerName = heartbeat != null ? heartbeat.worker() : fallbackWorker;
        String message =
                "worker pool push preference switch failed; keeping active subscription and will"
                        + " retry on next heartbeat (pool="
                        + poolName
                        + ", worker="
                        + workerName
                        + ", reason="
                        + reason
                        + ")";
        if (cause != null) {
            LOGGER.log(Level.WARNING, message, cause);
        } else {
            LOGGER.log(Level.WARNING, message);
        }
    }

    private static String failureReason(RuntimeException failure) {
        if (failure instanceof NativeServerException
                || failure.getCause() instanceof NativeServerException) {
            return "server refused replacement push subscription";
        }
        if (failure instanceof NativeProtocolException) {
            return "push subscription transport or timeout failure";
        }
        return failure.getClass().getSimpleName();
    }

    private ClaimDueOptions buildNextClaim(
            ClaimDueOptions priorClaim,
            List<String> nextPartitions,
            List<String> nextStates,
            boolean sliceForPool) {
        List<String> effectiveStates = nextStates != null ? nextStates : priorClaim.preferStates();
        List<String> effectivePartitions;
        WorkerPoolHeartbeat heartbeat = poolHeartbeat.get();
        if (nextPartitions != null) {
            effectivePartitions =
                    sliceForPool
                            ? WorkerHeartbeats.sliceAssignedPartitions(
                                    nextPartitions, effectiveStates)
                            : nextPartitions;
        } else if (heartbeat != null) {
            effectivePartitions = heartbeat.assignedPartitions(effectiveStates);
        } else {
            effectivePartitions = priorClaim.preferPartitions();
        }
        return withPreferences(priorClaim, effectivePartitions, effectiveStates);
    }

    private static boolean samePreferences(ClaimDueOptions left, ClaimDueOptions right) {
        return left.preferPartitions().equals(right.preferPartitions())
                && left.preferStates().equals(right.preferStates());
    }

    void registerPendingSubscription(long subscriptionId, long laneId) {
        stateLock.lock();
        try {
            if (!ended) {
                subscriptions.put(subscriptionId, new SubState(subscriptionId, laneId, false, 0));
            }
        } finally {
            stateLock.unlock();
        }
    }

    void unregisterPendingSubscription(long subscriptionId) {
        stateLock.lock();
        try {
            SubState sub = subscriptions.get(subscriptionId);
            if (sub != null && !sub.active && sub.inFlightGrants == 0) {
                subscriptions.remove(subscriptionId);
                draining.remove(subscriptionId);
            }
        } finally {
            stateLock.unlock();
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
        CloseSnapshot snapshot =
                snapshotAndEndForClose(
                        new FlowPushClosedException("flow push subscription is closed"));
        shutdownAndAwait(snapshot.rotationExecutor(), true);
        shutdownAndAwait(snapshot.maintenanceExecutor(), false);
        for (SubState sub : snapshot.subscriptions()) {
            if (!sub.closedByServer && sub.unsubscribed.compareAndSet(false, true)) {
                executor.sendPushUnsubscribeBestEffort(sub.id, sub.laneId);
            }
            executor.removePushSubscription(sub.id, this);
        }
        closePoolHeartbeat();
        closeLoginRenewal();
        awaitLatchQuietly(snapshot.asyncEndCleanup());
    }

    void attachPoolHeartbeat(WorkerPoolHeartbeat heartbeat) {
        boolean alreadyEnded;
        stateLock.lock();
        try {
            alreadyEnded = ended;
            if (!alreadyEnded) {
                poolHeartbeat.set(heartbeat);
            }
        } finally {
            stateLock.unlock();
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
        stateLock.lock();
        try {
            alreadyEnded = ended;
            if (!alreadyEnded) {
                loginRenewal.set(renewal);
            }
        } finally {
            stateLock.unlock();
        }
        if (alreadyEnded) {
            renewal.close();
        }
    }

    private void drainForLoginExpiry(String reason) {
        CloseSnapshot snapshot =
                snapshotAndEndForClose(
                        new FlowPushClosedException("flow push subscription draining: " + reason));
        shutdownAndAwait(snapshot.rotationExecutor(), true);
        shutdownAndAwait(snapshot.maintenanceExecutor(), false);
        boolean unsubscribe = LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED.equals(reason);
        for (SubState sub : snapshot.subscriptions()) {
            if (unsubscribe && !sub.closedByServer && sub.unsubscribed.compareAndSet(false, true)) {
                executor.sendPushUnsubscribeBestEffort(sub.id, sub.laneId);
            }
            executor.removePushSubscription(sub.id, this);
        }
        closePoolHeartbeat();
        awaitLatchQuietly(snapshot.asyncEndCleanup());
    }

    void deliver(long subscriptionId, List<ClaimedItem> jobs) {
        if (jobs.isEmpty()) {
            return;
        }
        LoginRenewal renewal = loginRenewal.get();
        if (renewal != null) {
            renewal.calibrateFromLeaseToken(jobs.get(0).leaseToken());
        }
        SubState unsubscribeTarget = null;
        stateLock.lock();
        try {
            if (ended) {
                return;
            }
            SubState sub = subscriptions.get(subscriptionId);
            if (sub != null) {
                sub.credits -= jobs.size();
                if (sub.readyToUnsubscribe()) {
                    sub.unsubscribing = true;
                    unsubscribeTarget = sub;
                } else if (sub.active && sub.credits <= 0L && sub.inFlightGrants == 0) {
                    drainingSlotAvailable.signalAll();
                }
            }
            batches.addLast(jobs);
            ready.signal();
        } finally {
            stateLock.unlock();
        }
        if (unsubscribeTarget != null) {
            dispatchUnsubscribeDraining(unsubscribeTarget);
        }
    }

    void endForSubscriptionId(long subscriptionId, RuntimeException cause) {
        Objects.requireNonNull(cause, "cause");
        long transferCredits = 0L;
        AsyncEndPlan endPlan = null;

        stateLock.lock();
        try {
            SubState sub = subscriptions.get(subscriptionId);
            if (sub == null) {
                return;
            }
            sub.closedByServer = true;
            sub.closeCause = cause;
            draining.remove(subscriptionId);
            drainingSlotAvailable.signalAll();
            if (sub.active) {
                endPlan = beginAsyncEndLocked(cause);
            } else {
                if (!ended) {
                    transferCredits = Math.max(0L, sub.credits);
                    sub.credits -= transferCredits;
                }
                if (sub.inFlightGrants == 0) {
                    subscriptions.remove(subscriptionId);
                }
            }
        } finally {
            stateLock.unlock();
        }

        if (endPlan != null) {
            executeAsyncEndPlan(endPlan);
            return;
        }
        if (transferCredits > 0L) {
            long creditsToTransfer = transferCredits;
            submitMaintenance(() -> transferCreditsToActive(creditsToTransfer));
        }
    }

    boolean end(RuntimeException cause) {
        Objects.requireNonNull(cause, "cause");
        AsyncEndPlan endPlan;
        stateLock.lock();
        try {
            endPlan = beginAsyncEndLocked(cause);
        } finally {
            stateLock.unlock();
        }
        if (endPlan == null) {
            return false;
        }
        executeAsyncEndPlan(endPlan);
        return true;
    }

    private void grantCreditsInternal(int credits, boolean throwOnError) {
        int amount = credits;
        long refusedTargetId = -1L;
        while (amount > 0) {
            SubState target = acquireGrantTarget(refusedTargetId, throwOnError);
            if (target == null) {
                return;
            }
            RuntimeException grantFailure = sendGrantAttempt(target, amount);
            GrantOutcome outcome = completeGrantAttempt(target, amount, grantFailure);
            if (outcome.unsubscribeTarget() != null) {
                dispatchUnsubscribeDraining(outcome.unsubscribeTarget());
            }
            if (outcome.nextAmount() > 0) {
                amount = outcome.nextAmount();
                refusedTargetId = target.id;
            } else {
                if (grantFailure != null) {
                    handleGrantFailure(grantFailure, throwOnError);
                }
                amount = 0;
            }
        }
    }

    private SubState acquireGrantTarget(long refusedTargetId, boolean throwOnError) {
        stateLock.lock();
        try {
            if (ended) {
                if (throwOnError) {
                    throw terminalError;
                }
                return null;
            }
            if (active.id == refusedTargetId) {
                // Active has not changed since this same subscription refused the grant.
                return null;
            }
            active.inFlightGrants++;
            return active;
        } finally {
            stateLock.unlock();
        }
    }

    private RuntimeException sendGrantAttempt(SubState target, int amount) {
        try {
            executor.sendPushCredit(target.id, target.laneId, amount);
            return null;
        } catch (RuntimeException failure) {
            return failure;
        }
    }

    private GrantOutcome completeGrantAttempt(
            SubState target, int amount, RuntimeException grantFailure) {
        SubState unsubscribeTarget = null;
        int nextAmount = 0;
        stateLock.lock();
        try {
            target.inFlightGrants--;
            if (grantFailure == null) {
                target.credits += amount;
                if (target.closedByServer) {
                    if (!ended) {
                        long transferCredits = Math.max(0L, target.credits);
                        target.credits -= transferCredits;
                        nextAmount = Math.toIntExact(transferCredits);
                    }
                    if (target.inFlightGrants == 0) {
                        subscriptions.remove(target.id);
                    }
                } else if (!ended && target.readyToUnsubscribe()) {
                    target.unsubscribing = true;
                    unsubscribeTarget = target;
                } else if (target.active && target.inFlightGrants == 0 && target.credits <= 0L) {
                    drainingSlotAvailable.signalAll();
                }
            } else {
                boolean closedOrUnknown =
                        isClosedOrUnknownSubscriptionError(grantFailure, target.closedByServer);
                if (closedOrUnknown && !ended && active.id != target.id) {
                    nextAmount = amount;
                }
                if (target.closedByServer) {
                    if (target.inFlightGrants == 0) {
                        subscriptions.remove(target.id);
                    }
                } else if (!ended && target.readyToUnsubscribe()) {
                    target.unsubscribing = true;
                    unsubscribeTarget = target;
                } else if (target.active && target.inFlightGrants == 0 && target.credits <= 0L) {
                    drainingSlotAvailable.signalAll();
                }
            }
        } finally {
            stateLock.unlock();
        }
        return new GrantOutcome(unsubscribeTarget, nextAmount);
    }

    private void handleGrantFailure(RuntimeException grantFailure, boolean throwOnError) {
        if (throwOnError) {
            throw grantFailure;
        }
        if (!isEnded()) {
            LOGGER.log(
                    Level.WARNING,
                    "failed to transfer push subscription credits onto replacement stream",
                    grantFailure);
        }
    }

    private void transferCreditsToActive(long totalCredits) {
        long remaining = totalCredits;
        while (remaining > 0L && !isEnded()) {
            int chunk = (int) Math.min(PushSubscriptionOptions.MAX_CREDITS, remaining);
            grantCreditsInternal(chunk, false);
            remaining -= chunk;
        }
    }

    private void dispatchUnsubscribeDraining(SubState target) {
        submitMaintenance(() -> unsubscribeAndRemove(target, true));
    }

    private void unsubscribeAndRemove(SubState target, boolean removeFromDraining) {
        try {
            if (target.unsubscribed.compareAndSet(false, true)) {
                executor.sendPushUnsubscribeBestEffort(target.id, target.laneId);
                if (Thread.currentThread().isInterrupted()) {
                    target.unsubscribed.set(false);
                }
            }
        } finally {
            executor.removePushSubscription(target.id, this);
            stateLock.lock();
            try {
                if (removeFromDraining) {
                    draining.remove(target.id);
                }
                SubState sub = subscriptions.get(target.id);
                if (sub != null && sub.inFlightGrants == 0) {
                    subscriptions.remove(target.id);
                }
                drainingSlotAvailable.signalAll();
            } finally {
                stateLock.unlock();
            }
        }
    }

    private void submitMaintenance(Runnable task) {
        ExecutorService target;
        stateLock.lock();
        try {
            if (ended) {
                return;
            }
            if (maintenanceExecutor == null) {
                maintenanceExecutor =
                        newSingleDaemonExecutor(
                                "ferricstore-push-maintenance-"
                                        + MAINTENANCE_THREAD_IDS.incrementAndGet());
            }
            target = maintenanceExecutor;
        } finally {
            stateLock.unlock();
        }
        try {
            target.execute(task);
        } catch (RejectedExecutionException ignored) {
            // Subscription is already closing or closed.
        }
    }

    private CloseSnapshot snapshotAndEndForClose(RuntimeException cause) {
        Objects.requireNonNull(cause, "cause");
        stateLock.lock();
        try {
            List<SubState> remaining = new ArrayList<>(subscriptions.values());
            subscriptions.clear();
            draining.clear();
            if (!ended) {
                ended = true;
                terminalError = cause;
                ready.signalAll();
                drainingSlotAvailable.signalAll();
            }
            ExecutorService rot = rotationExecutor;
            rotationExecutor = null;
            ExecutorService maint = maintenanceExecutor;
            maintenanceExecutor = null;
            pendingPoolPartitions = null;
            poolRotationScheduled = false;
            return new CloseSnapshot(remaining, rot, maint, asyncEndCleanup);
        } finally {
            stateLock.unlock();
        }
    }

    /** Must be called while holding {@link #stateLock}. */
    private AsyncEndPlan beginAsyncEndLocked(RuntimeException cause) {
        if (ended) {
            return null;
        }
        ended = true;
        terminalError = cause;
        ready.signalAll();
        drainingSlotAvailable.signalAll();
        List<SubState> remaining = new ArrayList<>(subscriptions.values());
        subscriptions.clear();
        draining.clear();
        ExecutorService rot = rotationExecutor;
        rotationExecutor = null;
        pendingPoolPartitions = null;
        poolRotationScheduled = false;

        boolean hasNetworkUnsubscribes = false;
        if (!executor.isTransportUnavailable()) {
            for (SubState sub : remaining) {
                if (!sub.closedByServer) {
                    hasNetworkUnsubscribes = true;
                    break;
                }
            }
        }
        boolean needsAsyncTask =
                hasNetworkUnsubscribes || poolHeartbeat.get() != null || loginRenewal.get() != null;
        ExecutorService maint = maintenanceExecutor;
        maintenanceExecutor = null;
        CountDownLatch cleanupLatch = null;
        if (needsAsyncTask) {
            if (maint == null) {
                maint =
                        newSingleDaemonExecutor(
                                "ferricstore-push-maintenance-"
                                        + MAINTENANCE_THREAD_IDS.incrementAndGet());
            }
            cleanupLatch = new CountDownLatch(1);
            asyncEndCleanup = cleanupLatch;
        }
        return new AsyncEndPlan(remaining, rot, maint, cleanupLatch);
    }

    private void executeAsyncEndPlan(AsyncEndPlan plan) {
        if (plan.rotationExecutor() != null) {
            plan.rotationExecutor().shutdownNow();
        }
        CountDownLatch latch = plan.cleanupLatch();
        ExecutorService maint = plan.maintenanceExecutor();
        if (latch == null || maint == null) {
            for (SubState sub : plan.subscriptions()) {
                executor.removePushSubscription(sub.id, this);
            }
            if (maint != null) {
                maint.shutdownNow();
            }
            if (latch != null) {
                latch.countDown();
            }
            return;
        }
        try {
            maint.execute(
                    () -> {
                        try {
                            for (SubState sub : plan.subscriptions()) {
                                if (!sub.closedByServer
                                        && sub.unsubscribed.compareAndSet(false, true)) {
                                    executor.sendPushUnsubscribeBestEffort(sub.id, sub.laneId);
                                }
                                executor.removePushSubscription(sub.id, this);
                            }
                            closePoolHeartbeat();
                            closeLoginRenewal();
                        } finally {
                            latch.countDown();
                            maint.shutdown();
                        }
                    });
        } catch (RejectedExecutionException ignored) {
            for (SubState sub : plan.subscriptions()) {
                executor.removePushSubscription(sub.id, this);
            }
            latch.countDown();
            maint.shutdownNow();
        }
    }

    private boolean isEnded() {
        stateLock.lock();
        try {
            return ended;
        } finally {
            stateLock.unlock();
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

    private static boolean isClosedOrUnknownSubscriptionError(
            RuntimeException error, boolean targetClosedByServer) {
        if (!(error instanceof NativeServerException serverError)) {
            return false;
        }
        if (serverError.status() != NativeProtocol.STATUS_ERROR
                && serverError.status() != NativeProtocol.STATUS_BAD_REQUEST) {
            return false;
        }
        if (targetClosedByServer) {
            return true;
        }
        String lower = serverError.serverMessage().toLowerCase(Locale.ROOT);
        return lower.contains("subscription")
                && (lower.contains("unknown")
                        || lower.contains("closed")
                        || lower.contains("not found")
                        || lower.contains("ended"));
    }

    private static ExecutorService newSingleDaemonExecutor(String threadName) {
        return Executors.newSingleThreadExecutor(
                task -> {
                    Thread thread = new Thread(task, threadName);
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private static void shutdownAndAwait(ExecutorService service, boolean interruptImmediately) {
        if (service == null) {
            return;
        }
        if (interruptImmediately) {
            service.shutdownNow();
        } else {
            service.shutdown();
        }
        try {
            if (!service.awaitTermination(EXECUTOR_SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                service.shutdownNow();
                if (!service.awaitTermination(
                        EXECUTOR_SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    LOGGER.log(
                            Level.FINE,
                            "push subscription helper executor did not terminate within {0} ms",
                            EXECUTOR_SHUTDOWN_TIMEOUT_MS);
                }
            }
        } catch (InterruptedException ignored) {
            service.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static void awaitLatchQuietly(CountDownLatch latch) {
        if (latch == null) {
            return;
        }
        try {
            if (!latch.await(END_CLEANUP_WAIT_MS, TimeUnit.MILLISECONDS)) {
                LOGGER.log(
                        Level.FINE,
                        "push subscription async cleanup did not finish within {0} ms",
                        END_CLEANUP_WAIT_MS);
            }
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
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

    private static final class SubState {
        private final long id;
        private final long laneId;
        private final AtomicBoolean unsubscribed = new AtomicBoolean();
        private boolean active;
        private boolean closedByServer;
        private boolean unsubscribing;
        private long credits;
        private int inFlightGrants;
        private RuntimeException closeCause;

        private SubState(long id, long laneId, boolean active, int initialCredits) {
            this.id = id;
            this.laneId = laneId;
            this.active = active;
            this.credits = initialCredits;
        }

        private boolean readyToUnsubscribe() {
            return !active
                    && !closedByServer
                    && !unsubscribing
                    && inFlightGrants == 0
                    && credits <= 0L;
        }
    }

    private enum RotationOutcome {
        APPLIED,
        UNCHANGED,
        FAILED,
        STOPPED
    }

    private record GrantOutcome(SubState unsubscribeTarget, int nextAmount) {}

    private record CloseSnapshot(
            List<SubState> subscriptions,
            ExecutorService rotationExecutor,
            ExecutorService maintenanceExecutor,
            CountDownLatch asyncEndCleanup) {}

    private record AsyncEndPlan(
            List<SubState> subscriptions,
            ExecutorService rotationExecutor,
            ExecutorService maintenanceExecutor,
            CountDownLatch cleanupLatch) {}
}
