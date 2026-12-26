package com.ferricstore;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Keeps a claimed Flow while a worker needs it: renews the lease each time a third of it has gone.
 *
 * <p>A renewal that fails is tried again with the next third. When the server says twice that the
 * lease is gone, there is nothing to keep: the renewals end, and the server refuses the outcome.
 */
final class LeaseRenewal implements AutoCloseable {
    private static final int TIMER_THREADS = 4;
    private static final AtomicInteger THREAD_IDS = new AtomicInteger();
    private static final ScheduledThreadPoolExecutor TIMER = timer();

    private final FerricStoreClient client;
    private final Supplier<ClaimedItem> claim;
    private final Object lock = new Object();
    private final AtomicBoolean asking = new AtomicBoolean();
    private final AtomicLong generation = new AtomicLong();
    private long leaseMs;
    private boolean closed;
    private boolean refused;
    private String refusedToken;
    private Future<?> ticks;

    private LeaseRenewal(FerricStoreClient client, long leaseMs, Supplier<ClaimedItem> claim) {
        this.client = client;
        this.leaseMs = leaseMs;
        this.claim = claim;
    }

    /**
     * Begins to renew.
     *
     * @param claim gives the tokens at the time of asking, which a step may have changed
     */
    static LeaseRenewal start(FerricStoreClient client, long leaseMs, Supplier<ClaimedItem> claim) {
        LeaseRenewal renewal = new LeaseRenewal(client, leaseMs, claim);
        client.registerLeaseRenewal(renewal);
        renewal.scheduleInitial();
        return renewal;
    }

    private void scheduleInitial() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            scheduleLocked(leaseMs);
        }
    }

    /** Updates the active lease duration and reschedules background renewals to match. */
    void updateLeaseMs(long newLeaseMs) {
        if (newLeaseMs <= 0) {
            return;
        }
        synchronized (lock) {
            if (closed) {
                return;
            }
            refused = false;
            refusedToken = null;
            if (leaseMs == newLeaseMs) {
                return;
            }
            leaseMs = newLeaseMs;
            generation.incrementAndGet();
            if (ticks != null) {
                ticks.cancel(false);
            }
            scheduleLocked(newLeaseMs);
        }
    }

    /** Adjusts the lease duration when application code extends this Flow's lease manually. */
    void onExternalExtend(String id, String leaseToken, long fencingToken, long newLeaseMs) {
        ClaimedItem held = claim.get();
        if (held != null
                && Objects.equals(held.id(), id)
                && Objects.equals(held.leaseToken(), leaseToken)
                && held.fencingToken() == fencingToken) {
            updateLeaseMs(newLeaseMs);
        }
    }

    @Override
    public void close() {
        synchronized (lock) {
            closeLocked();
        }
        client.unregisterLeaseRenewal(this);
    }

    private void closeLocked() {
        closed = true;
        if (ticks != null) {
            ticks.cancel(false);
            ticks = null;
        }
    }

    private void scheduleLocked(long activeLeaseMs) {
        long third = Math.max(1, activeLeaseMs / 3);
        ticks = TIMER.scheduleAtFixedRate(this::renew, third, third, TimeUnit.MILLISECONDS);
    }

    private void renew() {
        if (!asking.compareAndSet(false, true)) {
            return;
        }
        ClaimedItem held = null;
        String token = null;
        CompletableFuture<Object> answer = null;
        try {
            long activeLeaseMs;
            while (true) {
                long snapshotGen;
                synchronized (lock) {
                    if (closed) {
                        return;
                    }
                    activeLeaseMs = leaseMs;
                    snapshotGen = generation.get();
                }
                held = claim.get();
                if (held == null) {
                    return;
                }
                synchronized (lock) {
                    if (closed) {
                        return;
                    }
                    if (generation.get() == snapshotGen) {
                        break;
                    }
                }
            }
            token = held.leaseToken();
            answer = client.extendLeaseAsyncForWorker(held, activeLeaseMs);
        } catch (RuntimeException failure) {
            if (held != null) {
                answer = CompletableFuture.failedFuture(failure);
            }
        } finally {
            if (answer == null) {
                asking.set(false);
            }
        }
        if (answer != null) {
            String leaseToken = token;
            answer.whenComplete((ignored, failure) -> answered(leaseToken, failure));
        }
    }

    boolean isClosed() {
        synchronized (lock) {
            return closed;
        }
    }

    void answered(String leaseToken, Throwable failure) {
        boolean unregister = false;
        try {
            if (failure == null) {
                synchronized (lock) {
                    refused = false;
                    refusedToken = null;
                }
            } else if (FlowReleases.leaseGone(AsyncFutures.unwrap(failure))) {
                // A step that is on its way changes the token, so one refusal does not say much.
                synchronized (lock) {
                    if (refused && Objects.equals(leaseToken, refusedToken)) {
                        closeLocked();
                        unregister = true;
                    }
                    refused = true;
                    refusedToken = leaseToken;
                }
            }
        } finally {
            asking.set(false);
        }
        if (unregister) {
            client.unregisterLeaseRenewal(this);
        }
    }

    private static ScheduledThreadPoolExecutor timer() {
        ScheduledThreadPoolExecutor timer =
                new ScheduledThreadPoolExecutor(
                        TIMER_THREADS,
                        task -> {
                            Thread thread =
                                    new Thread(
                                            task,
                                            "ferricstore-lease-renewal-"
                                                    + THREAD_IDS.incrementAndGet());
                            thread.setDaemon(true);
                            return thread;
                        });
        timer.setRemoveOnCancelPolicy(true);
        timer.setKeepAliveTime(10, TimeUnit.SECONDS);
        timer.allowCoreThreadTimeOut(true);
        return timer;
    }
}
