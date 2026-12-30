package com.ferricstore;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;

/** The Flows a session has claimed. Its handlers or a drain settle each of them, once. */
final class HeldFlows {
    private static final long MAX_WAIT_MS = 1_000;
    private static final long IDLE_PAUSE_MS = 50;

    private final FerricStoreClient client;
    private final long leaseMs;
    private final boolean renewLeases;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition quiet = lock.newCondition();
    private final Set<Held> flows = new LinkedHashSet<>();
    private final AtomicReference<LoginRenewal> loginRenewal = new AtomicReference<>();
    // Claims, outcomes and releases that are on their way to the server.
    private int inFlight;
    // Set once a drain began.
    private ReleaseOutcome drain;
    private int released;
    private boolean interrupted;
    private RuntimeException failure;

    HeldFlows(FerricStoreClient client, long leaseMs, boolean renewLeases) {
        this.client = client;
        this.leaseMs = leaseMs;
        this.renewLeases = renewLeases;
    }

    void attachLoginRenewal(LoginRenewal renewal) {
        this.loginRenewal.set(renewal);
    }

    /** Claims and holds Flows. A draining worker gets none, and hands back what still arrives. */
    List<Held> claim(Supplier<List<FlowRecord>> claim) {
        lock.lock();
        try {
            if (drain != null) {
                return List.of();
            }
            inFlight++;
        } finally {
            lock.unlock();
        }
        try {
            List<FlowRecord> records = claim.get();
            calibrateLoginRenewal(records);
            List<Held> claimed = records.stream().map(Held::new).toList();
            if (hold(claimed)) {
                return claimed;
            }
            release(claimed.stream().map(Held::claim).toList());
            return List.of();
        } finally {
            settled();
        }
    }

    private void calibrateLoginRenewal(List<FlowRecord> records) {
        LoginRenewal renewal = loginRenewal.get();
        if (renewal == null || records.isEmpty()) {
            return;
        }
        for (FlowRecord record : records) {
            Long leaseDeadlineMs = record.leaseDeadlineMs();
            if (leaseDeadlineMs != null) {
                renewal.calibrateFromLease(leaseDeadlineMs, leaseMs);
                return;
            }
        }
    }

    /**
     * Claims, and waits for work until the time is over. It asks again each second, so a drain does
     * not wait for a claim that sleeps at the server.
     *
     * @param claim gets how long the server may wait, {@code null} for not at all
     */
    List<Held> claim(long waitMs, Function<Long, List<FlowRecord>> claim) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
        while (true) {
            long asked = System.nanoTime();
            long left = TimeUnit.NANOSECONDS.toMillis(deadline - asked);
            long wait = Math.min(left, MAX_WAIT_MS);
            List<Held> claimed = claim(() -> claim.apply(wait > 0 ? wait : null));
            if (!claimed.isEmpty() || wait <= 0 || draining()) {
                return claimed;
            }
            // A server that does not wait must not be asked without a pause.
            long early = wait - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - asked);
            if (early > 0 && !pause(Math.min(early, IDLE_PAUSE_MS))) {
                return claimed;
            }
        }
    }

    private static boolean pause(long millis) {
        try {
            Thread.sleep(millis);
            return true;
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** Stops claims and hands back what no handler has started. */
    void beginDrain(String reason) {
        List<ClaimedItem> waiting;
        lock.lock();
        try {
            if (drain == null) {
                drain = new ReleaseOutcome(reason, null);
            }
            waiting = take(Phase.WAITING);
            inFlight++;
        } finally {
            lock.unlock();
        }
        try {
            release(waiting);
        } finally {
            settled();
        }
    }

    /**
     * Stops new claims when temporary-login self-renewal hits max lifetime or permanent auth
     * refusal. Running handlers keep going so held Flows finish cleanly; unstarted Flows are handed
     * back on a best-effort basis when credentials are still valid.
     */
    void beginLoginExpiryDrain(boolean releaseWaiting) {
        List<ClaimedItem> waiting;
        ReleaseOutcome releaseOutcome;
        lock.lock();
        try {
            if (drain == null) {
                drain =
                        new ReleaseOutcome(
                                releaseWaiting ? "login_expiring" : "login_revoked", null);
            }
            releaseOutcome = drain;
            waiting = take(Phase.WAITING);
            inFlight++;
        } finally {
            lock.unlock();
        }
        try {
            if (releaseWaiting && !waiting.isEmpty()) {
                FlowReleases.Released result =
                        FlowReleases.releaseAll(client, waiting, releaseOutcome);
                lock.lock();
                try {
                    released += result.count();
                } finally {
                    lock.unlock();
                }
            }
        } finally {
            settled();
        }
    }

    /** Interrupts the handlers that still run and claims their Flows for release. */
    List<ClaimedItem> beginExpire() {
        lock.lock();
        try {
            List<ClaimedItem> running = take(Phase.RUNNING);
            interrupted |= !running.isEmpty();
            inFlight++;
            return running;
        } finally {
            lock.unlock();
        }
    }

    /** Hands back the Flows taken by {@link #beginExpire()} and clears its in-flight mark. */
    void finishExpire(List<ClaimedItem> running) {
        try {
            release(running);
        } finally {
            settled();
        }
    }

    /** Waits for what is on its way, then reports the drain or throws its first failure. */
    WorkerDrainResult drained() {
        lock.lock();
        try {
            while (inFlight > 0) {
                quiet.awaitUninterruptibly();
            }
            if (failure != null) {
                throw new FerricStoreException(
                        "drain could not release every Flow: " + failure.getMessage(), failure);
            }
            return new WorkerDrainResult(released, interrupted);
        } finally {
            lock.unlock();
        }
    }

    boolean handledBy(Thread thread) {
        lock.lock();
        try {
            return flows.stream().anyMatch(flow -> thread.equals(flow.handlerThread));
        } finally {
            lock.unlock();
        }
    }

    /** Forgets the Flows of an ended poll that no handler could start. */
    void endPoll() {
        lock.lock();
        try {
            flows.forEach(Held::endRenewal);
            flows.clear();
        } finally {
            lock.unlock();
        }
    }

    boolean draining() {
        lock.lock();
        try {
            return drain != null;
        } finally {
            lock.unlock();
        }
    }

    private boolean hold(List<Held> claimed) {
        lock.lock();
        try {
            if (drain != null) {
                return false;
            }
            flows.addAll(claimed);
            if (renewLeases) {
                claimed.forEach(Held::renewLease);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    private List<ClaimedItem> take(Phase phase) {
        List<ClaimedItem> claims = new ArrayList<>();
        for (Held flow : flows) {
            if (flow.phase == phase) {
                claims.add(flow.handBack());
            }
        }
        return claims;
    }

    private void release(List<ClaimedItem> claims) {
        if (claims.isEmpty()) {
            return;
        }
        FlowReleases.Released result = FlowReleases.releaseAll(client, claims, drain);
        lock.lock();
        try {
            released += result.count();
            failure = failure == null ? result.failure() : failure;
        } finally {
            lock.unlock();
        }
    }

    private void settled() {
        lock.lock();
        try {
            inFlight--;
            if (inFlight == 0) {
                quiet.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    private enum Phase {
        WAITING,
        RUNNING,
        SETTLING,
        HANDED_BACK
    }

    /** One claimed Flow. */
    final class Held {
        private final FlowRecord job;
        private Phase phase = Phase.WAITING;
        private Supplier<ClaimedItem> lease;
        private Thread handlerThread;
        private LeaseRenewal renewal;

        private Held(FlowRecord job) {
            this.job = job;
            this.lease = this::claim;
        }

        FlowRecord job() {
            return job;
        }

        /** Starts the handler on this thread, unless a drain took the Flow. */
        boolean start() {
            return start(this::claim);
        }

        /** Starts a handler whose durable steps may renew the lease. */
        boolean start(Supplier<ClaimedItem> currentLease) {
            lock.lock();
            try {
                if (phase != Phase.WAITING) {
                    return false;
                }
                phase = Phase.RUNNING;
                lease = currentLease;
                handlerThread = Thread.currentThread();
                return true;
            } finally {
                lock.unlock();
            }
        }

        /** Ends the handler; {@code false} when a drain took the Flow, so nothing may settle it. */
        boolean finish() {
            lock.lock();
            try {
                if (phase == Phase.HANDED_BACK) {
                    clearInterrupt();
                    return false;
                }
                phase = Phase.SETTLING;
                endRenewal();
                handlerThread = null;
                inFlight++;
                return true;
            } finally {
                lock.unlock();
            }
        }

        /** Must follow a successful {@link #start}, also when the handler failed. */
        void leave() {
            lock.lock();
            try {
                flows.remove(this);
                endRenewal();
                if (phase == Phase.SETTLING) {
                    settled();
                } else if (phase == Phase.HANDED_BACK) {
                    clearInterrupt();
                }
                handlerThread = null;
            } finally {
                lock.unlock();
            }
        }

        private void renewLease() {
            renewal = LeaseRenewal.start(client, leaseMs, this::heldClaim);
        }

        void updateLeaseMs(long newLeaseMs) {
            LeaseRenewal current;
            lock.lock();
            try {
                current = renewal;
            } finally {
                lock.unlock();
            }
            if (current != null) {
                current.updateLeaseMs(newLeaseMs);
            }
        }

        private void endRenewal() {
            if (renewal != null) {
                renewal.close();
                renewal = null;
            }
        }

        private ClaimedItem heldClaim() {
            lock.lock();
            try {
                return lease.get();
            } finally {
                lock.unlock();
            }
        }

        private ClaimedItem claim() {
            return new ClaimedItem(
                    job.id(), job.leaseToken(), job.fencingToken(), job.partitionKey());
        }

        private ClaimedItem handBack() {
            ClaimedItem current = lease.get();
            phase = Phase.HANDED_BACK;
            endRenewal();
            if (handlerThread != null) {
                handlerThread.interrupt();
            }
            return current;
        }

        // The drain's interrupt was for the handler, not for the thread's next task.
        private void clearInterrupt() {
            if (handlerThread != null) {
                Thread.interrupted();
                handlerThread = null;
            }
        }
    }
}
