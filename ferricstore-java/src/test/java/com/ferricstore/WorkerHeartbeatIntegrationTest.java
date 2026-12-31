package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.isHttpIntegration;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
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
        List<String> partitions = IntStream.range(0, 12).mapToObj(i -> pool + ":p" + i).toList();
        WorkerPoolOptions sharedPool =
                WorkerPoolOptions.builder(pool, partitions).ttlMs(10_000L).build();

        try (FerricStoreClient client = connectJson()) {
            seedQueuedFlows(client, queueType, partitions, 12);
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
