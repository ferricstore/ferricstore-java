package com.ferricstore;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/** The Flows a session has claimed. Its handlers or a drain settle each of them, once. */
final class HeldFlows {
    private final FerricStoreClient client;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition quiet = lock.newCondition();
    private final Set<Held> flows = new LinkedHashSet<>();
    // Claims, outcomes and releases that are on their way to the server.
    private int inFlight;
    // Set once a drain began.
    private ReleaseOutcome drain;
    private int released;
    private boolean interrupted;
    private RuntimeException failure;

    HeldFlows(FerricStoreClient client) {
        this.client = client;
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
            List<Held> claimed = claim.get().stream().map(Held::new).toList();
            if (hold(claimed)) {
                return claimed;
            }
            release(claimed.stream().map(Held::claim).toList());
            return List.of();
        } finally {
            settled();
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
            flows.clear();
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

        private ClaimedItem claim() {
            return new ClaimedItem(
                    job.id(), job.leaseToken(), job.fencingToken(), job.partitionKey());
        }

        private ClaimedItem handBack() {
            ClaimedItem current = lease.get();
            phase = Phase.HANDED_BACK;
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
