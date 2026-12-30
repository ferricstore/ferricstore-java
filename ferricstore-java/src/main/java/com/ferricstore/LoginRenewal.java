package com.ferricstore;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;

/**
 * Automatically keeps a self-renewable temporary login alive for as long as a worker or push
 * subscription runs, and triggers graceful drain when {@code maxExpiresAtMs} is reached or the
 * login is permanently revoked or expired.
 *
 * <p>No application configuration is required:
 *
 * <ul>
 *   <li>Clients without a username or authenticated as {@code default} are a zero-overhead no-op.
 *   <li>Other clients probe once with {@code ACL RENEW <username> TTL 604800}. Static users,
 *       fixed-lifetime logins ({@code maxExpiresAtMs == null}), older servers, and unfinalized
 *       upgrades disable renewal silently with zero retries.
 *   <li>Scheduling is immune to host wall-clock skew via a 4-tier clock calibration hierarchy
 *       anchored to {@link System#nanoTime()}.
 * </ul>
 */
final class LoginRenewal implements AutoCloseable {
    private static final long MAX_TTL_MS = IssueTemporaryLoginOptions.MAX_LIFETIME_SECONDS * 1_000L;
    private static final long MIN_DELAY_MS = 100L;
    private static final long SKEW_FALLBACK_MIN_MS = 1_000L;
    private static final long SKEW_FALLBACK_MAX_MS = 10_000L;
    private static final long INITIAL_BACKOFF_MS = 1_000L;
    private static final long MAX_BACKOFF_MS = 30_000L;
    private static final long CLOSE_JOIN_TIMEOUT_MS = 250L;
    private static final int MAX_CAUSE_DEPTH = 32;
    private static final AtomicInteger THREAD_IDS = new AtomicInteger();

    private final FerricStoreClient client;
    private final String username;
    private final Consumer<LoginExpiringEvent> onLoginExpiring;
    private final Consumer<String> onDrain;
    private final Scheduler scheduler;
    private final LongSupplier nanoTime;
    private final LongSupplier wallMillis;
    private final DoubleSupplier randomFraction;
    private final Object lock = new Object();

    private State state;
    private boolean inFlight;
    private CompletableFuture<Object> inFlightFuture;
    private Cancellable scheduledTask;
    private Long scheduledTargetNanos;
    private int retryAttempts;
    private long lastExpiresAtMs;
    private Long lastMaxExpiresAtMs;
    private boolean anchored;
    private boolean anchoredExact;
    private long anchoredServerNowMs;
    private long anchoredMonoNanos;
    private boolean expiringFired;

    private LoginRenewal(
            FerricStoreClient client,
            String username,
            Consumer<LoginExpiringEvent> onLoginExpiring,
            Consumer<String> onDrain,
            Scheduler scheduler,
            LongSupplier nanoTime,
            LongSupplier wallMillis,
            DoubleSupplier randomFraction,
            State initialState) {
        this.client = client;
        this.username = username;
        this.onLoginExpiring = onLoginExpiring;
        this.onDrain = onDrain;
        this.scheduler = scheduler;
        this.nanoTime = nanoTime;
        this.wallMillis = wallMillis;
        this.randomFraction = randomFraction;
        this.state = initialState;
    }

    static LoginRenewal start(
            FerricStoreClient client,
            Consumer<LoginExpiringEvent> onLoginExpiring,
            Consumer<String> onDrain) {
        return startInternal(
                client,
                onLoginExpiring,
                onDrain,
                null,
                System::nanoTime,
                System::currentTimeMillis,
                () -> ThreadLocalRandom.current().nextDouble());
    }

    static LoginRenewal startForTesting(
            FerricStoreClient client,
            Consumer<LoginExpiringEvent> onLoginExpiring,
            Consumer<String> onDrain,
            Scheduler scheduler,
            LongSupplier nanoTime,
            LongSupplier wallMillis,
            DoubleSupplier randomFraction) {
        return startInternal(
                client,
                onLoginExpiring,
                onDrain,
                Objects.requireNonNull(scheduler, "scheduler"),
                Objects.requireNonNull(nanoTime, "nanoTime"),
                Objects.requireNonNull(wallMillis, "wallMillis"),
                Objects.requireNonNull(randomFraction, "randomFraction"));
    }

    private static LoginRenewal startInternal(
            FerricStoreClient client,
            Consumer<LoginExpiringEvent> onLoginExpiring,
            Consumer<String> onDrain,
            Scheduler customScheduler,
            LongSupplier nanoTime,
            LongSupplier wallMillis,
            DoubleSupplier randomFraction) {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(onDrain, "onDrain");
        String username = client.configuredUsername();
        if (username == null
                || username.isEmpty()
                || "default".equals(username)
                || client.isLoginPermanentlyNonRenewable()) {
            return new LoginRenewal(
                    client,
                    username,
                    onLoginExpiring,
                    onDrain,
                    null,
                    nanoTime,
                    wallMillis,
                    randomFraction,
                    State.DISABLED);
        }
        Scheduler effectiveScheduler =
                customScheduler != null ? customScheduler : new DefaultScheduler();
        LoginRenewal renewal =
                new LoginRenewal(
                        client,
                        username,
                        onLoginExpiring,
                        onDrain,
                        effectiveScheduler,
                        nanoTime,
                        wallMillis,
                        randomFraction,
                        State.PROBING);
        renewal.scheduleInitialProbe();
        return renewal;
    }

    boolean isActive() {
        synchronized (lock) {
            return state == State.ACTIVE;
        }
    }

    /**
     * Calibrates the server clock from a Flow claim's {@code lease_deadline_ms - leaseMs} (Tier 2b)
     * and reschedules the next renewal sooner if required.
     */
    void calibrateFromLease(Long leaseDeadlineMs, long leaseMs) {
        if (leaseDeadlineMs == null || leaseDeadlineMs <= 0L || leaseMs <= 0L) {
            return;
        }
        long serverNowMs = leaseDeadlineMs - leaseMs;
        if (serverNowMs > 0L) {
            calibrateServerClock(serverNowMs, nanoTime.getAsLong(), true);
        }
    }

    /**
     * Best-effort server clock calibration from a compact push {@code lease_token} formatted as
     * {@code <worker>:<epochMs>:<seq>}. Ignored when the token does not match that shape.
     */
    void calibrateFromLeaseToken(String leaseToken) {
        if (leaseToken == null || leaseToken.isEmpty()) {
            return;
        }
        int lastColon = leaseToken.lastIndexOf(':');
        if (lastColon <= 0) {
            return;
        }
        int prevColon = leaseToken.lastIndexOf(':', lastColon - 1);
        if (prevColon < 0 || prevColon + 1 >= lastColon) {
            return;
        }
        long epochMs;
        try {
            epochMs = Long.parseLong(leaseToken.substring(prevColon + 1, lastColon));
        } catch (NumberFormatException ignored) {
            return;
        }
        if (epochMs <= 1_000_000_000_000L) {
            return;
        }
        long nowNanos = nanoTime.getAsLong();
        synchronized (lock) {
            if (state != State.ACTIVE || lastExpiresAtMs <= 0L) {
                return;
            }
            long delta = lastExpiresAtMs - epochMs;
            if (delta <= 0L || delta > MAX_TTL_MS) {
                return;
            }
        }
        calibrateServerClock(epochMs, nowNanos, true);
    }

    void calibrateServerClock(long serverNowMs, long observedMonoNanos, boolean exact) {
        if (serverNowMs <= 0L) {
            return;
        }
        synchronized (lock) {
            if (state == State.CLOSED
                    || state == State.DISABLED
                    || state == State.EXPIRED_OR_DRAINED) {
                return;
            }
            if (anchored && anchoredExact && !exact) {
                return;
            }
            anchored = true;
            anchoredExact = exact;
            anchoredServerNowMs = serverNowMs;
            anchoredMonoNanos = observedMonoNanos;

            if (state == State.ACTIVE
                    && !inFlight
                    && scheduledTargetNanos != null
                    && lastMaxExpiresAtMs != null) {
                long nowNanos = nanoTime.getAsLong();
                long remainingMs = lastExpiresAtMs - estimatedServerNowMsLocked(nowNanos);
                long headroomMs = Math.max(0L, lastMaxExpiresAtMs - lastExpiresAtMs);
                long newDelayMs =
                        computeDelayMs(remainingMs, headroomMs, randomFraction.getAsDouble());
                long newTargetNanos = nowNanos + TimeUnit.MILLISECONDS.toNanos(newDelayMs);
                if (newTargetNanos - scheduledTargetNanos < 0L) {
                    scheduleNextLocked(newDelayMs, nowNanos);
                }
            }
        }
    }

    @Override
    public void close() {
        Cancellable taskToCancel;
        CompletableFuture<Object> futureToCancel;
        synchronized (lock) {
            if (state == State.CLOSED) {
                return;
            }
            state = State.CLOSED;
            taskToCancel = scheduledTask;
            scheduledTask = null;
            scheduledTargetNanos = null;
            futureToCancel = inFlightFuture;
            inFlightFuture = null;
        }
        if (taskToCancel != null) {
            taskToCancel.cancel();
        }
        if (futureToCancel != null) {
            futureToCancel.cancel(false);
        }
        if (scheduler != null) {
            scheduler.shutdown();
        }
    }

    static long computeDelayMs(long remainingMs, long headroomMs, double rng01) {
        if (remainingMs <= 0L) {
            return MIN_DELAY_MS;
        }
        double clampedRng = Math.max(0.0d, Math.min(1.0d, rng01));
        double factor = 0.40d + (clampedRng * 0.20d);
        long delayMs = Math.round(remainingMs * factor);
        if (headroomMs > 0L && headroomMs < delayMs) {
            delayMs = headroomMs;
        }
        return Math.max(MIN_DELAY_MS, delayMs);
    }

    static long backoffMs(int attempt) {
        int shift = Math.max(0, Math.min(attempt, 5));
        return Math.min(MAX_BACKOFF_MS, INITIAL_BACKOFF_MS << shift);
    }

    private void scheduleInitialProbe() {
        synchronized (lock) {
            if (state != State.PROBING) {
                return;
            }
            scheduleNextLocked(0L, nanoTime.getAsLong());
        }
    }

    private void scheduleNextLocked(long delayMs, long nowNanos) {
        if (scheduledTask != null) {
            scheduledTask.cancel();
            scheduledTask = null;
        }
        if (scheduler == null
                || state == State.CLOSED
                || state == State.DISABLED
                || state == State.EXPIRED_OR_DRAINED) {
            scheduledTargetNanos = null;
            return;
        }
        long clampedDelay = Math.max(0L, delayMs);
        scheduledTargetNanos = nowNanos + TimeUnit.MILLISECONDS.toNanos(clampedDelay);
        scheduledTask = scheduler.schedule(this::attemptRenew, clampedDelay);
    }

    private void attemptRenew() {
        synchronized (lock) {
            if (state != State.PROBING && state != State.ACTIVE) {
                return;
            }
            if (inFlight) {
                return;
            }
            inFlight = true;
            scheduledTask = null;
            scheduledTargetNanos = null;
        }

        CompletableFuture<Object> future;
        try {
            future =
                    client.commandAsync(
                            List.of("ACL", "RENEW", username, "TTL", TemporaryLogins.MAX_TTL_ARG));
        } catch (RuntimeException failure) {
            handleRenewOutcome(null, failure);
            return;
        }

        synchronized (lock) {
            if (state == State.CLOSED) {
                inFlight = false;
                future.cancel(false);
                return;
            }
            inFlightFuture = future;
        }

        if (future.isDone()) {
            deliverCompletedFuture(future);
            return;
        }

        future.whenComplete(
                (raw, failure) -> {
                    Runnable finish = () -> handleRenewOutcome(raw, failure);
                    if (scheduler != null) {
                        synchronized (lock) {
                            if (state == State.CLOSED) {
                                inFlight = false;
                                inFlightFuture = null;
                                return;
                            }
                        }
                        try {
                            scheduler.schedule(finish, 0L);
                        } catch (RuntimeException rejected) {
                            synchronized (lock) {
                                inFlight = false;
                                inFlightFuture = null;
                            }
                        }
                    } else {
                        finish.run();
                    }
                });
    }

    private void deliverCompletedFuture(CompletableFuture<Object> future) {
        try {
            handleRenewOutcome(future.join(), null);
        } catch (RuntimeException error) {
            handleRenewOutcome(null, AsyncFutures.unwrap(error));
        }
    }

    private void handleRenewOutcome(Object raw, Throwable rawFailure) {
        Throwable failure = rawFailure == null ? null : AsyncFutures.unwrap(rawFailure);
        OutcomeDecision decision;
        synchronized (lock) {
            inFlight = false;
            inFlightFuture = null;
            if (state == State.CLOSED
                    || state == State.DISABLED
                    || state == State.EXPIRED_OR_DRAINED) {
                return;
            }
            decision = failure == null ? handleSuccessLocked(raw) : handleFailureLocked(failure);
        }

        if (decision.markNonRenewable()) {
            client.markLoginPermanentlyNonRenewable();
        }
        if (decision.expiringEvent() != null) {
            notifyDrainingAndCallback(decision.expiringEvent());
        }
        if (decision.shutdownAfter() && scheduler != null) {
            scheduler.shutdown();
        }
    }

    private OutcomeDecision handleSuccessLocked(Object raw) {
        TemporaryLogins.RenewReply reply;
        try {
            reply = TemporaryLogins.parseRenewReply(raw);
        } catch (RuntimeException parseError) {
            return handleFailureLocked(parseError);
        }
        TemporaryLoginRenewal renewal = reply.renewal();
        Long maxExpires = renewal.maxExpiresAtMs();
        if (maxExpires == null) {
            state = State.DISABLED;
            return new OutcomeDecision(null, true, true);
        }
        retryAttempts = 0;
        lastExpiresAtMs = renewal.expiresAtMs();
        lastMaxExpiresAtMs = maxExpires;
        // Pure server-clock comparison for max lifetime drain trigger.
        if (lastExpiresAtMs >= maxExpires) {
            state = State.EXPIRED_OR_DRAINED;
            return new OutcomeDecision(
                    fireEventOnceLocked(LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED),
                    false,
                    true);
        }
        state = State.ACTIVE;
        long nowNanos = nanoTime.getAsLong();
        long remainingMs = computeRemainingMsLocked(reply, nowNanos);
        long headroomMs = Math.max(0L, maxExpires - lastExpiresAtMs);
        long delayMs = computeDelayMs(remainingMs, headroomMs, randomFraction.getAsDouble());
        scheduleNextLocked(delayMs, nowNanos);
        return OutcomeDecision.NONE;
    }

    private OutcomeDecision handleFailureLocked(Throwable failure) {
        if (state == State.PROBING) {
            if (isPermanentProbeRefusal(failure)) {
                state = State.DISABLED;
                return new OutcomeDecision(null, shouldCacheNonRenewable(failure), true);
            }
            scheduleNextLocked(backoffMs(retryAttempts++), nanoTime.getAsLong());
            return OutcomeDecision.NONE;
        }
        if (state == State.ACTIVE) {
            if (isPermanentActiveRefusal(failure)) {
                state = State.EXPIRED_OR_DRAINED;
                return new OutcomeDecision(
                        fireEventOnceLocked(LoginExpiringEvent.REASON_REVOKED_OR_EXPIRED),
                        false,
                        true);
            }
            scheduleNextLocked(backoffMs(retryAttempts++), nanoTime.getAsLong());
        }
        return OutcomeDecision.NONE;
    }

    private LoginExpiringEvent fireEventOnceLocked(String reason) {
        if (expiringFired) {
            return null;
        }
        expiringFired = true;
        return new LoginExpiringEvent(username, lastExpiresAtMs, lastMaxExpiresAtMs, reason);
    }

    private record OutcomeDecision(
            LoginExpiringEvent expiringEvent, boolean markNonRenewable, boolean shutdownAfter) {
        private static final OutcomeDecision NONE = new OutcomeDecision(null, false, false);
    }

    private void notifyDrainingAndCallback(LoginExpiringEvent event) {
        try {
            onDrain.accept(event.reason());
        } catch (RuntimeException ignored) {
            // Drain notifications must never crash the renewal thread.
        }
        if (onLoginExpiring != null) {
            try {
                onLoginExpiring.accept(event);
            } catch (RuntimeException ignored) {
                // Swallow user callback errors so graceful drain always completes.
            }
        }
    }

    private long computeRemainingMsLocked(TemporaryLogins.RenewReply reply, long nowNanos) {
        long expiresAtMs = reply.renewal().expiresAtMs();
        long maxExpiresAtMs = reply.renewal().maxExpiresAtMs();

        // Tier 1: server-supplied remaining_ms / server_now_ms / ttl_ms in ACL RENEW.
        if (reply.remainingMs() != null) {
            anchorLocked(expiresAtMs - reply.remainingMs(), nowNanos, true);
            return reply.remainingMs();
        }
        if (reply.serverNowMs() != null) {
            anchorLocked(reply.serverNowMs(), nowNanos, true);
            return expiresAtMs - reply.serverNowMs();
        }
        if (reply.ttlMs() != null) {
            anchorLocked(expiresAtMs - reply.ttlMs(), nowNanos, true);
            return reply.ttlMs();
        }

        // Tier 1/2a: server clock observed from native HELLO/STARTUP or HTTP Date header.
        ServerClockSample observed = client.observedServerClock();
        if (observed != null && (!anchored || observed.exact() || !anchoredExact)) {
            anchorLocked(observed.serverNowMs(), observed.monoNanos(), observed.exact());
        }

        // Tier 3: anchored monotonic clock.
        if (anchored) {
            return expiresAtMs - estimatedServerNowMsLocked(nowNanos);
        }

        // Tier 4: uncalibrated idle native TCP fallback before first Flow claim.
        long wallRem = expiresAtMs - wallMillis.getAsLong();
        if (wallRem > 0L && wallRem <= MAX_TTL_MS) {
            return wallRem;
        }
        long headroom = Math.max(0L, maxExpiresAtMs - expiresAtMs);
        return Math.min(SKEW_FALLBACK_MAX_MS, Math.max(SKEW_FALLBACK_MIN_MS, headroom));
    }

    private void anchorLocked(long serverNowMs, long monoNanos, boolean exact) {
        if (serverNowMs <= 0L) {
            return;
        }
        if (anchored && anchoredExact && !exact) {
            return;
        }
        anchored = true;
        anchoredExact = exact;
        anchoredServerNowMs = serverNowMs;
        anchoredMonoNanos = monoNanos;
    }

    private long estimatedServerNowMsLocked(long nowNanos) {
        return anchoredServerNowMs + TimeUnit.NANOSECONDS.toMillis(nowNanos - anchoredMonoNanos);
    }

    private static boolean isPermanentProbeRefusal(Throwable failure) {
        Throwable current = failure;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (isAuthOrPermissionException(current)) {
                return true;
            }
            String lower = lowerMessage(current);
            if (lower.contains("noperm")
                    || lower.contains("no temporary login")
                    || lower.contains("unknown subcommand")
                    || lower.contains("format level")
                    || lower.contains("cluster.upgrade finalize")
                    || lower.contains("noauth")
                    || lower.contains("wrongpass")
                    || lower.contains("unauthenticated")
                    || lower.contains("unauthorized")) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean shouldCacheNonRenewable(Throwable failure) {
        Throwable current = failure;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (current instanceof NativeServerException nse
                    && nse.status() == NativeProtocol.STATUS_NOPERM) {
                return true;
            }
            if (current instanceof HttpCommandException hce
                    && ("noperm".equals(hce.errorCode()) || "forbidden".equals(hce.errorCode()))) {
                return true;
            }
            String lower = lowerMessage(current);
            if (lower.contains("noperm")
                    || lower.contains("unknown subcommand")
                    || lower.contains("format level")
                    || lower.contains("cluster.upgrade finalize")) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean isPermanentActiveRefusal(Throwable failure) {
        Throwable current = failure;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (isAuthOrPermissionException(current)) {
                return true;
            }
            String lower = lowerMessage(current);
            if (lower.contains("noauth")
                    || lower.contains("wrongpass")
                    || lower.contains("no temporary login")
                    || lower.contains("noperm")
                    || lower.contains("unauthenticated")
                    || lower.contains("unauthorized")) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean isAuthOrPermissionException(Throwable error) {
        if (error instanceof NativeServerException nse) {
            int status = nse.status();
            return status == NativeProtocol.STATUS_AUTH || status == NativeProtocol.STATUS_NOPERM;
        }
        if (error instanceof HttpTransportException hte) {
            int status = hte.statusCode();
            return status == 401 || status == 403 || isAuthOrPermissionCode(hte.errorCode());
        }
        return error instanceof HttpCommandException hce && isAuthOrPermissionCode(hce.errorCode());
    }

    private static boolean isAuthOrPermissionCode(String code) {
        if (code == null) {
            return false;
        }
        return switch (code.toLowerCase(Locale.ROOT)) {
            case "auth", "unauthenticated", "unauthorized", "noperm", "forbidden" -> true;
            default -> false;
        };
    }

    private static String lowerMessage(Throwable error) {
        String message = error.getMessage();
        return message == null ? "" : message.toLowerCase(Locale.ROOT);
    }

    private enum State {
        PROBING,
        ACTIVE,
        DISABLED,
        EXPIRED_OR_DRAINED,
        CLOSED
    }

    @FunctionalInterface
    interface Cancellable {
        void cancel();
    }

    interface Scheduler {
        Cancellable schedule(Runnable task, long delayMs);

        void shutdown();
    }

    private static final class DefaultScheduler implements Scheduler {
        private final AtomicReference<Thread> workerThread = new AtomicReference<>();
        private final ScheduledThreadPoolExecutor executor;

        private DefaultScheduler() {
            this.executor =
                    new ScheduledThreadPoolExecutor(
                            1,
                            task -> {
                                Thread thread =
                                        new Thread(
                                                task,
                                                "ferricstore-login-renewal-"
                                                        + THREAD_IDS.incrementAndGet());
                                thread.setDaemon(true);
                                workerThread.set(thread);
                                return thread;
                            });
            this.executor.setRemoveOnCancelPolicy(true);
            this.executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
            this.executor.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
        }

        @Override
        public Cancellable schedule(Runnable task, long delayMs) {
            ScheduledFuture<?> future = executor.schedule(task, delayMs, TimeUnit.MILLISECONDS);
            return () -> future.cancel(false);
        }

        @Override
        public void shutdown() {
            if (Thread.currentThread().equals(workerThread.get())) {
                executor.shutdown();
                return;
            }
            executor.shutdownNow();
            try {
                executor.awaitTermination(CLOSE_JOIN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
