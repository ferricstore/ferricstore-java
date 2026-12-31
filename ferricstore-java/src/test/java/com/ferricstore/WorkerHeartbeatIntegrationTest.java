package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.isHttpIntegration;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Live tests for ADR-067 worker heartbeats, worker pool opt-in workers, push rotation, and 3-node
 * cluster follower routing against ferricstore2 v0.2.18.
 */
@Timeout(120)
final class WorkerHeartbeatIntegrationTest {
    private static final Logger PUSH_LOGGER =
            Logger.getLogger(FlowPushSubscription.class.getName());
    private static final Pattern READY_PORT_PATTERN = Pattern.compile("^READY port=(\\d+)\\b");
    private final String runId = suffix();

    @BeforeEach
    void needsAServer() {
        assumeIntegration();
    }

    @Test
    void heartbeatListAndLeavePartitionWorkAcrossWorkers() {
        String pool = "hb-pool-" + runId;
        List<String> partitions = IntStream.range(0, 12).mapToObj(i -> pool + ":p" + i).toList();

        try (FerricStoreClient client = connectJson()) {
            WorkerHeartbeatResult w1Only =
                    client.workerHeartbeat(
                            WorkerHeartbeatOptions.builder(pool, "w1", partitions)
                                    .ttlMs(15_000)
                                    .build());
            assertEquals(partitions, w1Only.assignedPartitions());
            assertEquals(1L, w1Only.workers());
            assertTrue(w1Only.epoch() > 0L);

            WorkerHeartbeatResult w2Joined =
                    client.workerHeartbeat(
                            WorkerHeartbeatOptions.builder(pool, "w2", partitions)
                                    .ttlMs(15_000)
                                    .build());
            assertEquals(2L, w2Joined.workers());
            assertTrue(w2Joined.epoch() > w1Only.epoch());

            WorkerHeartbeatResult w1After =
                    client.workerHeartbeat(
                            WorkerHeartbeatOptions.builder(pool, "w1", partitions)
                                    .ttlMs(15_000)
                                    .build());
            assertEquals(w2Joined.epoch(), w1After.epoch());

            // The two workers' assignments must be disjoint and cover all 12 partitions!
            Set<String> w1Set = new HashSet<>(w1After.assignedPartitions());
            Set<String> w2Set = new HashSet<>(w2Joined.assignedPartitions());
            Set<String> union = new HashSet<>(w1Set);
            union.addAll(w2Set);
            assertEquals(new HashSet<>(partitions), union);
            assertEquals(partitions.size(), w1Set.size() + w2Set.size());

            // FLOW.WORKERS lists both live workers and respects LIMIT.
            WorkerPoolList listed = client.listWorkers(pool);
            assertEquals(2L, listed.count());
            assertEquals(2, listed.workers().size());
            assertEquals(
                    List.of("w1", "w2"),
                    listed.workers().stream().map(PoolWorkerInfo::worker).toList());
            assertEquals(
                    1,
                    client.listWorkers(ListWorkersOptions.builder(pool).limit(1).build())
                            .workers()
                            .size());

            // Leaving immediately reassigns all partitions to w1!
            client.workerLeave(pool, "w2");
            WorkerHeartbeatResult w1AloneAgain =
                    client.workerHeartbeat(
                            WorkerHeartbeatOptions.builder(pool, "w1", partitions)
                                    .ttlMs(15_000)
                                    .build());
            assertEquals(1L, w1AloneAgain.workers());
            assertEquals(partitions, w1AloneAgain.assignedPartitions());

            // Leaving is idempotent even when worker is unknown.
            client.workerLeave(pool, "w2");
            client.workerLeave(pool, "w1");
            assertEquals(0L, client.listWorkers(pool).count());
        }
    }

    @Test
    void queueWorkerWorkflowWorkerAndPushWithWorkerPoolJoinClaimAndLeaveCleanly() {
        String pool = "wp-pool-" + runId;
        String queueType = "wp-q-" + runId;
        String wfType = "wp-wf-" + runId;
        List<String> partitions = List.of(pool + ":a", pool + ":b", pool + ":c", pool + ":d");

        try (FerricStoreClient client = connectJson()) {
            long now = System.currentTimeMillis();
            for (int i = 0; i < partitions.size(); i++) {
                client.create(
                        CreateOptions.builder("q-" + runId + "-" + i, queueType)
                                .partitionKey(partitions.get(i))
                                .payload(Map.of("i", i))
                                .runAtMs(now - (4 - i) * 100L)
                                .build());
            }

            WorkerPoolOptions qPool =
                    WorkerPoolOptions.builder(pool, partitions)
                            .ttlMs(5_000)
                            .worker("q-worker-1")
                            .build();
            try (QueueWorkerSession session =
                    new QueueClient(client)
                            .queue(queueType)
                            .worker("q-worker-1")
                            .partitionKey("ANY")
                            .workerPool(qPool)
                            .openSession(job -> "ok")) {
                assertEquals(1L, client.listWorkers(pool).count());
                QueueWorkerResult result = session.runOnce();
                assertEquals(4, result.completed());
            }
            // Close sent FLOW.WORKER_LEAVE!
            assertEquals(0L, client.listWorkers(pool).count());

            // WorkflowWorker with workerPool + preferStates.
            client.create(
                    CreateOptions.builder("wf-" + runId + "-1", wfType)
                            .state("letter")
                            .partitionKey(partitions.get(0))
                            .runAtMs(now - 200)
                            .build());
            client.create(
                    CreateOptions.builder("wf-" + runId + "-2", wfType)
                            .state("draw")
                            .partitionKey(partitions.get(0))
                            .runAtMs(now - 100)
                            .build());
            List<String> order = new ArrayList<>();
            Workflow wf =
                    new WorkflowClient(client)
                            .workflow(wfType, "letter")
                            .state(
                                    "letter",
                                    ctx -> {
                                        order.add("letter");
                                        return Outcomes.complete("done");
                                    })
                            .state(
                                    "draw",
                                    ctx -> {
                                        order.add("draw");
                                        return Outcomes.complete("done");
                                    });
            WorkerPoolOptions wfPool =
                    WorkerPoolOptions.builder(pool, partitions)
                            .ttlMs(5_000)
                            .worker("wf-worker-1")
                            .build();
            try (WorkflowWorkerSession session =
                    wf.worker("wf-worker-1", List.of("letter", "draw"))
                            .partitionKey("ANY")
                            .preferStates(List.of("draw"))
                            .workerPool(wfPool)
                            .openSession()) {
                assertEquals(1L, client.listWorkers(pool).count());
                assertEquals(2, session.runOnce());
                assertEquals(List.of("draw", "letter"), order);
            }
            assertEquals(0L, client.listWorkers(pool).count());

            // Push subscription with workerPool on native TCP.
            if (!isHttpIntegration()) {
                String pushType = "wp-push-" + runId;
                WorkerPoolOptions pushPool =
                        WorkerPoolOptions.builder(pool, partitions)
                                .ttlMs(1_500)
                                .worker("push-worker-1")
                                .build();
                try (FlowPushSubscription sub =
                        client.openPushSubscription(
                                PushSubscriptionOptions.builder(
                                                ClaimDueOptions.builder(pushType, "push-worker-1")
                                                        .partitionKey("ANY")
                                                        .build())
                                        .initialCredits(4)
                                        .maxBatch(4)
                                        .workerPool(pushPool)
                                        .build())) {
                    assertEquals(1L, client.listWorkers(pool).count());
                    client.create(
                            CreateOptions.builder("p-" + runId + "-1", pushType)
                                    .partitionKey(partitions.get(0))
                                    .build());
                    List<ClaimedItem> batch = sub.nextBatch(Duration.ofSeconds(5));
                    assertNotNull(batch);
                    assertEquals(1, batch.size());
                    client.completeMany(
                            CompleteManyOptions.builder(batch)
                                    .independent(true)
                                    .returnOkOnSuccess(true)
                                    .build());
                }
                assertEquals(0L, client.listWorkers(pool).count());
            }
        }
    }

    @Test
    void threeNodeClusterLeaderServesWorkerHeartbeatsAndFollowerRoutes(@TempDir Path clusterDir)
            throws Exception {
        assumeFalse(isHttpIntegration());
        String binary = System.getenv("FERRICSTORE_BINARY");
        assumeTrue(
                binary != null && Files.isExecutable(Path.of(binary)),
                "set FERRICSTORE_BINARY to run 3-node cluster heartbeat test");

        String loopback = ClusterNodeTestSupport.loopbackHost();
        int[] nativePorts = ClusterNodeTestSupport.freeThreePorts();
        int[] peerPorts = ClusterNodeTestSupport.freeThreePorts();
        String nodesArg = ClusterNodeTestSupport.clusterNodesArg(loopback, nativePorts, peerPorts);

        List<Process> processes = new ArrayList<>();
        try {
            for (int i = 0; i < 3; i++) {
                processes.add(
                        ClusterNodeTestSupport.startStaticNode(
                                binary,
                                clusterDir.resolve("node-" + (i + 1)),
                                loopback,
                                nativePorts[i],
                                peerPorts[i],
                                nodesArg,
                                i + 1));
            }

            int leaderIdx = findLeader(loopback, nativePorts);
            assertTrue(leaderIdx >= 0, "cluster failed to elect a leader within 40s");
            int followerIdx = (leaderIdx + 1) % 3;

            String pool = "cluster-pool-" + runId;
            List<String> parts = List.of(pool + ":a", pool + ":b", pool + ":c");

            try (FerricStoreClient leader =
                            FerricStoreClient.connect(
                                    "ferric://" + loopback + ":" + nativePorts[leaderIdx],
                                    new JsonCodec());
                    FerricStoreClient follower =
                            FerricStoreClient.connect(
                                    "ferric://" + loopback + ":" + nativePorts[followerIdx],
                                    new JsonCodec())) {
                WorkerHeartbeatResult beat =
                        leader.workerHeartbeat(
                                WorkerHeartbeatOptions.builder(pool, "w1", parts)
                                        .ttlMs(10_000)
                                        .build());
                assertEquals(parts, beat.assignedPartitions());
                assertEquals(1L, beat.workers());
                assertEquals(1L, leader.listWorkers(pool).count());

                // Verify follower behavior on leader-only worker heartbeat commands:
                // ferricstore2 either forwards to leader or refuses with STATUS_REROUTE.
                try {
                    WorkerHeartbeatResult viaFollower =
                            follower.workerHeartbeat(
                                    WorkerHeartbeatOptions.builder(pool, "w2", parts)
                                            .ttlMs(10_000)
                                            .build());
                    assertEquals(2L, viaFollower.workers());
                    assertEquals(2L, leader.listWorkers(pool).count());
                    leader.workerLeave(pool, "w2");
                } catch (NativeServerException reroute) {
                    assertEquals(
                            NativeProtocol.STATUS_REROUTE,
                            reroute.status(),
                            "expected STATUS_REROUTE from follower, got: " + reroute.getMessage());
                }

                leader.workerLeave(pool, "w1");
                assertEquals(0L, leader.listWorkers(pool).count());
                assertFalse(leader.listWorkers(pool).workers().iterator().hasNext());
            }
        } finally {
            ClusterNodeTestSupport.destroyAll(processes);
        }
    }

    @Test
    void rawPushSubscriptionSwitchesNeverLeakLeasedFlowsOrStall() throws Exception {
        assumeFalse(isHttpIntegration(), "push subscriptions require native TCP");
        String type = "push-switch-" + runId;
        List<String> partitions = List.of("p-0", "p-1", "p-2", "p-3");
        int totalSeeded = 2_000;
        int initialCredits = 1;

        try (FerricStoreClient subClient = connectJson();
                FerricStoreClient workClient = connectJson();
                FerricStoreClient watchClient = connectJson()) {
            seedQueuedFlows(workClient, type, partitions, totalSeeded);

            AtomicBoolean stop = new AtomicBoolean();
            AtomicInteger switches = new AtomicInteger();
            AtomicInteger switchErrors = new AtomicInteger();
            AtomicLong maxRunning = new AtomicLong();
            Thread watcher = startRunningWatcher(watchClient, type, partitions, stop, maxRunning);

            int completed = 0;
            boolean stalled = false;
            try (FlowPushSubscription sub =
                    subClient.openPushSubscription(
                            PushSubscriptionOptions.builder(
                                            ClaimDueOptions.builder(type, "push-switch-w")
                                                    .partitionKey("ANY")
                                                    .leaseMs(60_000L)
                                                    .build())
                                    .initialCredits(initialCredits)
                                    .maxBatch(1)
                                    .build())) {
                Thread switcher =
                        startPreferenceSwitcher(sub, partitions, stop, switches, switchErrors);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                while (System.nanoTime() < deadline && completed < totalSeeded) {
                    List<ClaimedItem> batch = sub.nextBatch(Duration.ofSeconds(3));
                    if (batch == null) {
                        stalled = true;
                        break;
                    }
                    for (ClaimedItem item : batch) {
                        completeItem(workClient, item);
                        completed++;
                        sub.grantCredits(1);
                    }
                }
                stop.set(true);
                switcher.join(5_000L);
                watcher.join(5_000L);
                completed += drainRemaining(sub, workClient);
            } finally {
                stop.set(true);
                watcher.join(5_000L);
            }

            long finalRunning = countRunning(watchClient, type, partitions);
            long peakRunning = maxRunning.get();
            assertFalse(stalled, "push subscription stalled after " + completed + " jobs");
            assertTrue(completed > 0, "expected completed jobs > 0");
            assertTrue(switches.get() > 0, "expected preference switches > 0");
            assertEquals(0, switchErrors.get(), "unexpected updatePreferences errors");
            assertBoundedRunning(
                    initialCredits, peakRunning, finalRunning, switches.get(), completed);
        }
    }

    @Test
    void poolPushWorkerReassignmentsNeverLeakLeasedFlowsOrStall() throws Exception {
        assumeFalse(isHttpIntegration(), "push subscriptions require native TCP");
        String type = "pool-push-" + runId;
        String pool = "pool-push-hb-" + runId;
        List<String> partitions = IntStream.range(0, 8).mapToObj(i -> "p-" + i).toList();
        int totalSeeded = 1_500;
        int initialCredits = 8;

        try (FerricStoreClient subClient = connectJson();
                FerricStoreClient workClient = connectJson();
                FerricStoreClient churnClient = connectJson();
                FerricStoreClient watchClient = connectJson()) {
            seedQueuedFlows(workClient, type, partitions, totalSeeded);

            AtomicBoolean stop = new AtomicBoolean();
            AtomicLong maxRunning = new AtomicLong();
            Thread watcher = startRunningWatcher(watchClient, type, partitions, stop, maxRunning);
            Thread churner = newPoolChurner(churnClient, pool, partitions, stop);

            WorkerPoolOptions poolOptions =
                    WorkerPoolOptions.builder(pool, partitions).ttlMs(1_000L).build();
            int completed = 0;
            boolean stalled = false;
            long initialSubId;
            long finalSubId;
            try (FlowPushSubscription sub =
                    subClient.openPushSubscription(
                            PushSubscriptionOptions.builder(
                                            ClaimDueOptions.builder(type, "pool-push-w")
                                                    .partitionKey("ANY")
                                                    .leaseMs(60_000L)
                                                    .build())
                                    .initialCredits(initialCredits)
                                    .maxBatch(4)
                                    .workerPool(poolOptions)
                                    .build())) {
                initialSubId = sub.id();
                churner.start();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
                while (System.nanoTime() < deadline && completed < totalSeeded) {
                    List<ClaimedItem> batch = sub.nextBatch(Duration.ofSeconds(3));
                    if (batch == null) {
                        stalled = true;
                        break;
                    }
                    Thread.sleep(5L);
                    for (ClaimedItem item : batch) {
                        completeItem(workClient, item);
                        completed++;
                    }
                    sub.grantCredits(batch.size());
                }
                finalSubId = sub.id();
                stop.set(true);
                churner.join(5_000L);
                watcher.join(5_000L);
                completed += drainRemaining(sub, workClient);
            } finally {
                stop.set(true);
                churner.join(5_000L);
                watcher.join(5_000L);
            }

            long finalRunning = countRunning(watchClient, type, partitions);
            long peakRunning = maxRunning.get();
            assertFalse(stalled, "pool push worker stalled after " + completed + " jobs");
            assertTrue(completed > 0, "expected completed jobs > 0");
            assertTrue(
                    finalSubId > initialSubId,
                    "expected at least one pool-driven push rotation (initialSubId="
                            + initialSubId
                            + ", finalSubId="
                            + finalSubId
                            + ")");
            assertBoundedRunning(
                    initialCredits,
                    peakRunning,
                    finalRunning,
                    finalSubId - initialSubId,
                    completed);
            assertEquals(0L, watchClient.listWorkers(pool).count());
        }
    }

    @Test
    void threeWorkersWithDefaultNamesSharePoolDisjointly() {
        String pool = "three-pool-" + runId;
        String queueType = "three-q-" + runId;
        // 48 partitions makes the rendezvous-hashing chance of an empty share ~3.5e-9.
        List<String> partitions = IntStream.range(0, 48).mapToObj(i -> pool + ":p" + i).toList();
        WorkerPoolOptions sharedPool =
                WorkerPoolOptions.builder(pool, partitions).ttlMs(10_000L).build();

        try (FerricStoreClient client = connectJson()) {
            seedQueuedFlows(client, queueType, partitions.subList(0, 12), 12);
            try (QueueWorkerSession s1 =
                            new QueueClient(client)
                                    .queue(queueType)
                                    .worker("shared-label")
                                    .partitionKey("ANY")
                                    .batchSize(4)
                                    .workerPool(sharedPool)
                                    .openSession(job -> "ok");
                    QueueWorkerSession s2 =
                            new QueueClient(client)
                                    .queue(queueType)
                                    .worker("shared-label")
                                    .partitionKey("ANY")
                                    .batchSize(4)
                                    .workerPool(sharedPool)
                                    .openSession(job -> "ok");
                    QueueWorkerSession s3 =
                            new QueueClient(client)
                                    .queue(queueType)
                                    .worker("shared-label")
                                    .partitionKey("ANY")
                                    .batchSize(4)
                                    .workerPool(sharedPool)
                                    .openSession(job -> "ok")) {
                WorkerPoolList listed = client.listWorkers(pool);
                assertEquals(
                        3L, listed.count(), "three workers must register as 3 distinct members");
                assertEquals(3, listed.workers().size());
                Set<String> names = new HashSet<>();
                long totalAssigned = 0L;
                for (PoolWorkerInfo info : listed.workers()) {
                    assertTrue(names.add(info.worker()), "duplicate worker name: " + info.worker());
                    assertTrue(
                            info.assigned() > 0L, "expected each worker assigned > 0 partitions");
                    totalAssigned += info.assigned();
                }
                assertEquals(partitions.size(), totalAssigned);

                int handled =
                        s1.runOnce().completed()
                                + s2.runOnce().completed()
                                + s3.runOnce().completed();
                assertEquals(12, handled);
            }
        }

        try (FerricStoreClient observer = connectJson()) {
            assertEquals(0L, observer.listWorkers(pool).count());
        }
    }

    @Test
    void refusedPoolPushSwitchLogsOnceRetriesPerHeartbeatAndSwitchesWhenRoomOpens()
            throws Exception {
        assumeFalse(isHttpIntegration(), "push subscriptions require native TCP");
        String type = "refused-pool-" + runId;
        String pool = "refused-pool-hb-" + runId;
        // 24 partitions ensures rendezvous hashing deterministically reassigns work to "other".
        List<String> partitions = IntStream.range(0, 24).mapToObj(i -> "p-" + i).toList();
        WarningCaptureHandler capture = new WarningCaptureHandler();
        PUSH_LOGGER.addHandler(capture);
        try (FerricStoreClient subClient = connectJson();
                FerricStoreClient otherClient = connectJson();
                AuxiliarySubscriptions auxiliary = new AuxiliarySubscriptions()) {
            ClaimDueOptions claim =
                    ClaimDueOptions.builder(type, "w-refused").partitionKey("ANY").build();
            WorkerPoolOptions poolOptions =
                    WorkerPoolOptions.builder(pool, partitions)
                            .ttlMs(1_500L) // periodic heartbeat every 500 ms
                            .worker("w-refused")
                            .build();
            try (FlowPushSubscription sub =
                    subClient.openPushSubscription(
                            PushSubscriptionOptions.builder(claim)
                                    .initialCredits(1)
                                    .maxBatch(1)
                                    .workerPool(poolOptions)
                                    .build())) {
                long initialId = sub.id();
                for (int i = 0; i < 63; i++) {
                    auxiliary.add(
                            subClient.openPushSubscription(
                                    PushSubscriptionOptions.builder(claim)
                                            .initialCredits(0)
                                            .maxBatch(1)
                                            .build()));
                }

                // Join a second worker with matching short TTL (kept alive by a background beat) so
                // the server's startup settling window clears quickly while all 64 slots are full.
                AtomicBoolean keepOtherAlive = new AtomicBoolean(true);
                otherClient.workerHeartbeat(
                        WorkerHeartbeatOptions.builder(pool, "other", partitions)
                                .ttlMs(1_500L)
                                .build());
                Thread otherBeater =
                        new Thread(
                                () -> {
                                    while (keepOtherAlive.get()) {
                                        try {
                                            Thread.sleep(400L);
                                            if (keepOtherAlive.get()) {
                                                otherClient.workerHeartbeat(
                                                        WorkerHeartbeatOptions.builder(
                                                                        pool, "other", partitions)
                                                                .ttlMs(1_500L)
                                                                .build());
                                            }
                                        } catch (InterruptedException ignored) {
                                            Thread.currentThread().interrupt();
                                            return;
                                        } catch (RuntimeException ignored) {
                                            return;
                                        }
                                    }
                                },
                                "refused-pool-other-beater");
                otherBeater.setDaemon(true);
                otherBeater.start();
                try {
                    // Wait for the server's pool settling window to finish so w-refused adopts the
                    // reduced partition assignment while all 64 push slots are occupied.
                    long settleDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (otherClient.listWorkers(pool).settling()
                            && System.nanoTime() < settleDeadline) {
                        Thread.sleep(100L);
                    }
                    assertFalse(
                            otherClient.listWorkers(pool).settling(),
                            "pool did not exit settling window within 10s");

                    // Hold all 64 slots full across ~5 periodic heartbeats (2.5 s at 500 ms):
                    // must stay on the old active subscription and emit exact 1 WARNING log.
                    Thread.sleep(2_500L);
                    assertEquals(
                            initialId,
                            sub.id(),
                            "subscription must remain on original active id while all 64 slots are"
                                    + " full");
                    assertEquals(
                            1,
                            capture.warnings.size(),
                            "expected exactly 1 WARNING log across consecutive refused heartbeats,"
                                    + " got: "
                                    + capture.warnings);
                    String warning = capture.warnings.get(0).getMessage();
                    assertTrue(warning.contains("pool=" + pool), warning);
                    assertTrue(warning.contains("worker=w-refused"), warning);

                    // Free 1 slot: next heartbeat returning the same assignment MUST switch!
                    auxiliary.closeFirst();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                    while (sub.id() == initialId && System.nanoTime() < deadline) {
                        Thread.sleep(50L);
                    }
                    assertNotEquals(
                            initialId,
                            sub.id(),
                            "pool push subscription failed to retry and switch after freeing 1"
                                    + " slot");
                } finally {
                    keepOtherAlive.set(false);
                    otherBeater.interrupt();
                    otherBeater.join(2_000L);
                }
            } finally {
                try {
                    otherClient.workerLeave(pool, "other");
                } catch (RuntimeException ignored) {
                    // Best-effort cleanup.
                }
            }
        } finally {
            PUSH_LOGGER.removeHandler(capture);
        }
    }

    @Test
    void timedOutReplacementSubscribeCleansUpGhostSlotAndConnectionStaysHealthy(
            @TempDir Path serverDir) throws Exception {
        assumeFalse(isHttpIntegration(), "push subscriptions require native TCP");
        assumeFalse(
                System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win"),
                "SIGSTOP/SIGCONT requires POSIX");
        String binary = System.getenv("FERRICSTORE_BINARY");
        assumeTrue(
                binary != null && Files.isExecutable(Path.of(binary)),
                "set FERRICSTORE_BINARY to run isolated SIGSTOP/SIGCONT push timeout test");

        String loopback = ClusterNodeTestSupport.loopbackHost();
        Files.createDirectories(serverDir.resolve("data"));
        Path serverLog = serverDir.resolve("server.log");
        Process server =
                new ProcessBuilder(
                                binary,
                                "--data-dir",
                                serverDir.resolve("data").toString(),
                                "--host",
                                loopback,
                                "--port",
                                "0",
                                "--client-clock",
                                "true")
                        .redirectErrorStream(true)
                        .redirectOutput(serverLog.toFile())
                        .start();
        long pid = server.pid();
        boolean stopped = false;
        try {
            int port = awaitServerReadyPort(server, serverLog);
            String url = "ferric://" + loopback + ":" + port;
            String type = "sigstop-push-" + runId;
            try (NativeExecutor nativeExec =
                            NativeExecutor.connectWithOptions(
                                    url,
                                    NativeTransportOptions.defaults(),
                                    System::nanoTime,
                                    Duration.ofMillis(400));
                    FerricStoreClient client =
                            FerricStoreClient.fromExecutor(nativeExec, new JsonCodec());
                    AuxiliarySubscriptions auxiliary = new AuxiliarySubscriptions()) {
                // Seed and consume 1 job so the initial subscription drains to 0 credits cleanly.
                client.create(
                        CreateOptions.builder(type + "-seed", type).partitionKey("p-0").build());
                ClaimDueOptions claim =
                        ClaimDueOptions.builder(type, "w-sigstop").partitionKey("ANY").build();
                try (FlowPushSubscription sub =
                        client.openPushSubscription(
                                PushSubscriptionOptions.builder(claim)
                                        .initialCredits(1)
                                        .maxBatch(1)
                                        .build())) {
                    List<ClaimedItem> seedBatch = sub.nextBatch(Duration.ofSeconds(3));
                    assertNotNull(seedBatch);
                    assertEquals(1, seedBatch.size());
                    completeItem(client, seedBatch.get(0));

                    // Switch before SIGSTOP succeeds cleanly and drains sub 1 immediately.
                    sub.updatePreferences(List.of("p-1"), null);
                    long idBeforeStop = sub.id();

                    // SIGSTOP child server, trigger replacement SUBSCRIBE timeout, ALWAYS SIGCONT.
                    sendSignal("STOP", pid);
                    stopped = true;
                    try {
                        NativeProtocolException timeout =
                                assertThrows(
                                        NativeProtocolException.class,
                                        () -> sub.updatePreferences(List.of("p-2"), null));
                        assertEquals(RequestDelivery.UNKNOWN, timeout.delivery());
                        assertEquals(
                                idBeforeStop,
                                sub.id(),
                                "active subscription must stay unchanged after timed-out switch");
                    } finally {
                        sendSignal("CONT", pid);
                        stopped = false;
                    }

                    // Connection must stay healthy: next 3 switches succeed with monotonic IDs!
                    sub.updatePreferences(List.of("p-2"), null);
                    long idAfterFirst = sub.id();
                    assertTrue(
                            idAfterFirst > idBeforeStop + 1L,
                            "timed-out subscription id must never be reused (before="
                                    + idBeforeStop
                                    + ", after="
                                    + idAfterFirst
                                    + ")");
                    sub.updatePreferences(List.of("p-3"), null);
                    assertEquals(idAfterFirst + 1L, sub.id());
                    sub.updatePreferences(List.of("p-0"), null);
                    assertEquals(idAfterFirst + 2L, sub.id());

                    // 63 auxiliary 0-credit subscriptions must open on the SAME connection (0
                    // leaked ghost slots out of the 64-subscription limit).
                    for (int i = 0; i < 63; i++) {
                        auxiliary.add(
                                client.openPushSubscription(
                                        PushSubscriptionOptions.builder(claim)
                                                .initialCredits(0)
                                                .maxBatch(1)
                                                .build()));
                    }
                    assertEquals(63, auxiliary.size());
                }
            }
        } finally {
            if (stopped) {
                try {
                    sendSignal("CONT", pid);
                } catch (IOException | InterruptedException ignored) {
                    // Best-effort resume before forcible destroy.
                }
            }
            server.destroyForcibly();
            server.waitFor(5, TimeUnit.SECONDS);
        }
    }

    private static int awaitServerReadyPort(Process server, Path serverLog)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            if (Files.exists(serverLog)) {
                for (String line : Files.readAllLines(serverLog, StandardCharsets.UTF_8)) {
                    Matcher matcher = READY_PORT_PATTERN.matcher(line);
                    if (matcher.find()) {
                        try {
                            return Integer.parseInt(matcher.group(1));
                        } catch (NumberFormatException error) {
                            throw new AssertionError(
                                    "invalid READY port in server log line: " + line, error);
                        }
                    }
                }
            }
            if (!server.isAlive()) {
                break;
            }
            Thread.sleep(50L);
        }
        String output =
                Files.exists(serverLog) ? Files.readString(serverLog, StandardCharsets.UTF_8) : "";
        throw new AssertionError(
                "isolated ferricstore2 server did not emit READY port=...; output:\n" + output);
    }

    private static void sendSignal(String signal, long pid)
            throws IOException, InterruptedException {
        Process kill = new ProcessBuilder("/bin/kill", "-" + signal, Long.toString(pid)).start();
        int exit = kill.waitFor();
        assertEquals(0, exit, "failed to send SIG" + signal + " to pid " + pid);
    }

    private static final class AuxiliarySubscriptions implements AutoCloseable {
        private final List<FlowPushSubscription> subscriptions = new ArrayList<>();

        private void add(FlowPushSubscription subscription) {
            subscriptions.add(subscription);
        }

        private int size() {
            return subscriptions.size();
        }

        private void closeFirst() {
            subscriptions.remove(0).close();
        }

        @Override
        public void close() {
            for (FlowPushSubscription subscription : subscriptions) {
                try {
                    subscription.close();
                } catch (RuntimeException ignored) {
                    // Best-effort cleanup.
                }
            }
            subscriptions.clear();
        }
    }

    private static final class WarningCaptureHandler extends Handler {
        private final List<LogRecord> warnings = new CopyOnWriteArrayList<>();

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                warnings.add(record);
            }
        }

        @Override
        public void flush() {
            // Nothing to flush.
        }

        @Override
        public void close() {
            // Nothing to close.
        }
    }

    private static Thread startRunningWatcher(
            FerricStoreClient watchClient,
            String type,
            List<String> partitions,
            AtomicBoolean stop,
            AtomicLong maxRunning) {
        Thread watcher =
                new Thread(
                        () -> {
                            while (!stop.get()) {
                                long running = countRunning(watchClient, type, partitions);
                                maxRunning.accumulateAndGet(running, Math::max);
                                try {
                                    Thread.sleep(20L);
                                } catch (InterruptedException ignored) {
                                    return;
                                }
                            }
                        },
                        "push-running-watcher");
        watcher.setDaemon(true);
        watcher.start();
        return watcher;
    }

    private static Thread startPreferenceSwitcher(
            FlowPushSubscription sub,
            List<String> partitions,
            AtomicBoolean stop,
            AtomicInteger switches,
            AtomicInteger switchErrors) {
        Thread switcher =
                new Thread(
                        () -> {
                            for (int i = 0; !stop.get(); i++) {
                                try {
                                    sub.updatePreferences(
                                            List.of(partitions.get(i % partitions.size())), null);
                                    switches.incrementAndGet();
                                } catch (RuntimeException error) {
                                    if (!stop.get()) {
                                        switchErrors.incrementAndGet();
                                    }
                                }
                                try {
                                    Thread.sleep(5L);
                                } catch (InterruptedException ignored) {
                                    return;
                                }
                            }
                        },
                        "push-switch-rotator");
        switcher.setDaemon(true);
        switcher.start();
        return switcher;
    }

    private static Thread newPoolChurner(
            FerricStoreClient churnClient,
            String pool,
            List<String> partitions,
            AtomicBoolean stop) {
        Thread churner =
                new Thread(
                        () -> {
                            try {
                                for (int round = 0; round < 4 && !stop.get(); round++) {
                                    if (round % 2 == 0) {
                                        long holdUntil =
                                                System.nanoTime()
                                                        + TimeUnit.MILLISECONDS.toNanos(1_600L);
                                        while (System.nanoTime() < holdUntil && !stop.get()) {
                                            churnClient.workerHeartbeat(
                                                    WorkerHeartbeatOptions.builder(
                                                                    pool, "other", partitions)
                                                            .ttlMs(1_000L)
                                                            .build());
                                            Thread.sleep(300L);
                                        }
                                    } else {
                                        churnClient.workerLeave(pool, "other");
                                        Thread.sleep(1_600L);
                                    }
                                }
                            } catch (InterruptedException ignored) {
                                Thread.currentThread().interrupt();
                            } finally {
                                try {
                                    churnClient.workerLeave(pool, "other");
                                } catch (RuntimeException ignored) {
                                    // Best-effort cleanup.
                                }
                            }
                        },
                        "pool-push-churner");
        churner.setDaemon(true);
        return churner;
    }

    private static void completeItem(FerricStoreClient workClient, ClaimedItem item) {
        workClient.complete(
                CompleteOptions.builder(item.id(), item.leaseToken(), item.fencingToken())
                        .partitionKey(item.partitionKey())
                        .build());
    }

    private static int drainRemaining(FlowPushSubscription sub, FerricStoreClient workClient) {
        int drained = 0;
        while (true) {
            List<ClaimedItem> leftover = sub.nextBatch(Duration.ofMillis(300));
            if (leftover == null) {
                return drained;
            }
            for (ClaimedItem item : leftover) {
                completeItem(workClient, item);
                drained++;
            }
        }
    }

    private static void assertBoundedRunning(
            int initialCredits, long peakRunning, long finalRunning, long switches, int completed) {
        assertTrue(
                peakRunning <= initialCredits + 2,
                "expected peak running <= "
                        + (initialCredits + 2)
                        + " but observed peakRunning="
                        + peakRunning
                        + ", finalRunning="
                        + finalRunning
                        + ", switches="
                        + switches
                        + ", completed="
                        + completed);
        assertEquals(
                0L,
                finalRunning,
                "expected 0 leaked leased Flows after drain, got "
                        + finalRunning
                        + " (peakRunning="
                        + peakRunning
                        + ", switches="
                        + switches
                        + ", completed="
                        + completed
                        + ")");
    }

    private static void seedQueuedFlows(
            FerricStoreClient client, String type, List<String> partitions, int count) {
        for (int start = 0; start < count; start += 200) {
            seedQueuedBatch(client, type, partitions, start, Math.min(count, start + 200));
        }
    }

    private static void seedQueuedBatch(
            FerricStoreClient client, String type, List<String> partitions, int start, int end) {
        List<CreateItem> items =
                IntStream.range(start, end)
                        .mapToObj(
                                i ->
                                        new CreateItem(
                                                type + "-" + i,
                                                "",
                                                partitions.get(i % partitions.size())))
                        .toList();
        client.createMany(CreateManyOptions.builder(type, items).state("queued").build());
    }

    private static long countRunning(
            FerricStoreClient client, String type, List<String> partitions) {
        long running = 0L;
        for (String partition : partitions) {
            Map<String, Object> info =
                    Resp.parseKv(client.command("FLOW.INFO", type, "PARTITION", partition));
            running += Resp.number(info.get("running"));
        }
        return running;
    }

    private static int findLeader(String host, int[] ports) throws InterruptedException {
        WorkerHeartbeatOptions probeOptions =
                new WorkerHeartbeatOptions("leader-probe", "probe", List.of("p0"));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (System.nanoTime() < deadline) {
            for (int i = 0; i < ports.length; i++) {
                if (isLeader(host, ports[i], probeOptions)) {
                    return i;
                }
            }
            Thread.sleep(200L);
        }
        return -1;
    }

    private static boolean isLeader(String host, int port, WorkerHeartbeatOptions probeOptions) {
        try (FerricStoreClient probe = FerricStoreClient.connect("ferric://" + host + ":" + port)) {
            probe.workerHeartbeat(probeOptions);
            probe.workerLeave("leader-probe", "probe");
            return true;
        } catch (RuntimeException ignored) {
            return false;
        }
    }
}
