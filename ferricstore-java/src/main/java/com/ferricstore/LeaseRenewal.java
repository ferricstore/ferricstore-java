package com.ferricstore;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Keeps a claimed Flow while a worker needs it: renews the lease each time a third of it has gone.
 *
 * <p>A renewal that fails is tried again with the next third. When the server says twice that the
 * lease is gone, there is nothing to keep: the renewals end, and the server refuses the outcome.
 */
final class LeaseRenewal implements AutoCloseable {
    private static final ScheduledThreadPoolExecutor TIMER = timer();

    private final FerricStoreClient client;
    private final long leaseMs;
    private final Supplier<ClaimedItem> claim;
    private final AtomicBoolean asking = new AtomicBoolean();
    private final Future<?> ticks;

    // Written by one renewal at a time.
    @SuppressWarnings("PMD.AvoidUsingVolatile")
    private volatile String refusedToken;

    private LeaseRenewal(FerricStoreClient client, long leaseMs, Supplier<ClaimedItem> claim) {
        this.client = client;
        this.leaseMs = leaseMs;
        this.claim = claim;
        long third = Math.max(1, leaseMs / 3);
        this.ticks = TIMER.scheduleAtFixedRate(this::renew, third, third, TimeUnit.MILLISECONDS);
    }

    /**
     * Begins to renew.
     *
     * @param claim gives the tokens at the time of asking, which a step may have changed
     */
    static LeaseRenewal start(FerricStoreClient client, long leaseMs, Supplier<ClaimedItem> claim) {
        return new LeaseRenewal(client, leaseMs, claim);
    }

    @Override
    public void close() {
        ticks.cancel(false);
    }

    private void renew() {
        if (!asking.compareAndSet(false, true)) {
            return;
        }
        ClaimedItem held = claim.get();
        CompletableFuture<Object> answer;
        try {
            answer = client.extendLeaseAsyncForWorker(held, leaseMs);
        } catch (RuntimeException failure) {
            answer = CompletableFuture.failedFuture(failure);
        }
        answer.whenComplete((ignored, failure) -> answered(held.leaseToken(), failure));
    }

    private void answered(String leaseToken, Throwable failure) {
        if (failure != null && FlowReleases.leaseGone(AsyncFutures.unwrap(failure))) {
            // A step that is on its way changes the token, so one refusal does not say much.
            if (leaseToken.equals(refusedToken)) {
                close();
            }
            refusedToken = leaseToken;
        }
        asking.set(false);
    }

    private static ScheduledThreadPoolExecutor timer() {
        ScheduledThreadPoolExecutor timer =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            Thread thread = new Thread(task, "ferricstore-lease-renewal");
                            thread.setDaemon(true);
                            return thread;
                        });
        timer.setRemoveOnCancelPolicy(true);
        timer.setKeepAliveTime(10, TimeUnit.SECONDS);
        timer.allowCoreThreadTimeOut(true);
        return timer;
    }
}
