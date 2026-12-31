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
