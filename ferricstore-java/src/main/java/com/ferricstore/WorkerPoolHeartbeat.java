package com.ferricstore;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Manages the opt-in {@code FLOW.WORKER_HEARTBEAT} / {@code FLOW.WORKER_LEAVE} lifecycle for a
 * worker session, async poll, or push subscription.
 */
final class WorkerPoolHeartbeat implements AutoCloseable {
    static final Duration LEAVE_TIMEOUT = Duration.ofSeconds(2);
    private static final long CLOSE_JOIN_TIMEOUT_MS = 250L;
    private static final AtomicInteger THREAD_IDS = new AtomicInteger();
    private static final Logger LOGGER = Logger.getLogger(WorkerPoolHeartbeat.class.getName());

    private final FerricStoreClient client;
    private final String pool;
    private final String worker;
    private final List<String> partitionKeys;
    private final Long ttlMs;
    private final long intervalMs;
    private final Consumer<List<String>> onPartitionsChanged;
    private final ScheduledThreadPoolExecutor scheduler;
    private final Object lock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private List<String> assignedPartitions = List.of();
    private ScheduledFuture<?> scheduledTask;

    private WorkerPoolHeartbeat(
            FerricStoreClient client,
            WorkerPoolOptions options,
            String defaultWorkerPrefix,
            Consumer<List<String>> onPartitionsChanged) {
        this.client = Objects.requireNonNull(client, "client");
        Objects.requireNonNull(options, "options");
        this.pool = options.pool();
        this.worker = resolveWorkerName(options.worker(), defaultWorkerPrefix);
        this.partitionKeys = options.partitionKeys();
        this.ttlMs = options.ttlMs();
        this.intervalMs = Math.max(1L, options.effectiveTtlMs() / 3L);
        this.onPartitionsChanged = onPartitionsChanged;
        this.scheduler = createScheduler();
    }

    static WorkerPoolHeartbeat start(
            FerricStoreClient client,
            WorkerPoolOptions options,
            String defaultWorkerPrefix,
            Consumer<List<String>> onPartitionsChanged) {
        WorkerPoolHeartbeat heartbeat =
                new WorkerPoolHeartbeat(client, options, defaultWorkerPrefix, onPartitionsChanged);
        boolean started = false;
        try {
            WorkerHeartbeatResult initial = heartbeat.sendHeartbeat();
            heartbeat.applyResult(initial, false);
            heartbeat.startPeriodic();
            started = true;
            return heartbeat;
        } finally {
            if (!started) {
                heartbeat.shutdownScheduler();
            }
        }
    }

    String pool() {
        return pool;
    }

    String worker() {
        return worker;
    }

    long intervalMs() {
        return intervalMs;
    }

    List<String> assignedPartitions(List<String> preferStates) {
        List<String> current;
        synchronized (lock) {
            current = assignedPartitions;
        }
        return WorkerHeartbeats.sliceAssignedPartitions(current, preferStates);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        shutdownScheduler();
        client.workerLeaveBestEffort(pool, worker, LEAVE_TIMEOUT);
    }

    private void startPeriodic() {
        synchronized (lock) {
            if (closed.get()) {
                return;
            }
            scheduledTask =
                    scheduler.scheduleWithFixedDelay(
                            this::periodicBeat, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        }
    }

    private void periodicBeat() {
        if (closed.get()) {
            return;
        }
        try {
            WorkerHeartbeatResult result = sendHeartbeat();
            applyResult(result, true);
        } catch (RuntimeException failure) {
            // Keep the last known partition assignment so claiming never stops and
            // scheduleWithFixedDelay never terminates silently on unexpected runtime failures.
            if (!closed.get()) {
                LOGGER.log(
                        Level.WARNING,
                        "worker pool heartbeat failed; keeping last assigned partitions (pool="
                                + pool
                                + ", worker="
                                + worker
                                + ")",
                        failure);
            }
        }
    }

    private WorkerHeartbeatResult sendHeartbeat() {
        return client.workerHeartbeat(
                new WorkerHeartbeatOptions(pool, worker, partitionKeys, ttlMs));
    }

    private void applyResult(WorkerHeartbeatResult result, boolean notify) {
        List<String> updated = null;
        synchronized (lock) {
            if (closed.get()) {
                return;
            }
            // settling == true: keep prior partitions, adopt answer only if we have none yet.
            // settling == false: always adopt answer even if epoch is unchanged.
            boolean adopt = !result.settling() || assignedPartitions.isEmpty();
            if (adopt) {
                List<String> next = List.copyOf(result.assignedPartitions());
                if (!next.equals(assignedPartitions)) {
                    assignedPartitions = next;
                    updated = next;
                }
            }
        }
        if (notify && updated != null && onPartitionsChanged != null && !closed.get()) {
            try {
                onPartitionsChanged.accept(updated);
            } catch (RuntimeException failure) {
                // Listener failures must never kill the heartbeat scheduler.
                if (!closed.get()) {
                    LOGGER.log(
                            Level.WARNING,
                            "worker pool partition-change listener failed (pool="
                                    + pool
                                    + ", worker="
                                    + worker
                                    + ")",
                            failure);
                }
            }
        }
    }

    private void shutdownScheduler() {
        ScheduledFuture<?> task;
        synchronized (lock) {
            task = scheduledTask;
            scheduledTask = null;
        }
        if (task != null) {
            task.cancel(false);
        }
        scheduler.shutdownNow();
        try {
            scheduler.awaitTermination(CLOSE_JOIN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    static String resolveWorkerName(String explicit, String defaultPrefix) {
        if (explicit != null) {
            return explicit;
        }
        String suffix = "-" + UUID.randomUUID();
        String base =
                defaultPrefix == null || defaultPrefix.isBlank() ? "worker" : defaultPrefix.trim();
        int maxBaseBytes =
                WorkerHeartbeatOptions.MAX_NAME_BYTES
                        - suffix.getBytes(StandardCharsets.UTF_8).length;
        String prefix = truncateUtf8(base, maxBaseBytes);
        return (prefix.isEmpty() ? "worker" : prefix) + suffix;
    }

    private static String truncateUtf8(String text, int maxBytes) {
        if (text.getBytes(StandardCharsets.UTF_8).length <= maxBytes) {
            return text;
        }
        StringBuilder out = new StringBuilder();
        int bytes = 0;
        int index = 0;
        while (index < text.length()) {
            int codePoint = text.codePointAt(index);
            int charCount = Character.charCount(codePoint);
            int cpBytes =
                    codePoint <= 0x7F ? 1 : codePoint <= 0x7FF ? 2 : codePoint <= 0xFFFF ? 3 : 4;
            if (bytes + cpBytes > maxBytes) {
                break;
            }
            out.appendCodePoint(codePoint);
            bytes += cpBytes;
            index += charCount;
        }
        return out.toString();
    }

    private static ScheduledThreadPoolExecutor createScheduler() {
        ScheduledThreadPoolExecutor executor =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            Thread thread =
                                    new Thread(
                                            task,
                                            "ferricstore-worker-heartbeat-"
                                                    + THREAD_IDS.incrementAndGet());
                            thread.setDaemon(true);
                            return thread;
                        });
        executor.setRemoveOnCancelPolicy(true);
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        executor.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
        return executor;
    }
}
