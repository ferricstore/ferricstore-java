package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.EOFException;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
final class WorkerHeartbeatTest {
    private static final Logger HEARTBEAT_LOGGER =
            Logger.getLogger(WorkerPoolHeartbeat.class.getName());

    @Test
    void validatesHeartbeatListAndPoolOptions() {
        String bytes256 = "a".repeat(256);
        String bytes257 = "a".repeat(257);
        String multiByte257 = "é".repeat(129); // 258 UTF-8 bytes
        List<String> keys1024 = IntStream.range(0, 1_024).mapToObj(i -> "p" + i).toList();
        List<String> keys1025 = IntStream.range(0, 1_025).mapToObj(i -> "p" + i).toList();

        // Valid boundaries.
        WorkerHeartbeatOptions validBeat =
                WorkerHeartbeatOptions.builder(bytes256, bytes256, keys1024).ttlMs(1_000).build();
        assertEquals(1_000L, validBeat.ttlMs());
        assertEquals(1_024, validBeat.partitionKeys().size());
        assertEquals(
                600_000L,
                WorkerHeartbeatOptions.builder("p", "w", List.of("k"))
                        .ttlMs(600_000)
                        .build()
                        .ttlMs());
        assertEquals(1, ListWorkersOptions.builder("p").limit(1).build().limit());
        assertEquals(1_000, ListWorkersOptions.builder("p").limit(1_000).build().limit());

        // Invalid pool/worker lengths & blank.
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerHeartbeatOptions("", "w", List.of("k")));
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerHeartbeatOptions(bytes257, "w", List.of("k")));
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerHeartbeatOptions("p", multiByte257, List.of("k")));

        // Invalid partitionKeys.
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerHeartbeatOptions("p", "w", List.of()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerHeartbeatOptions("p", "w", keys1025));
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerHeartbeatOptions("p", "w", List.of("")));
        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerHeartbeatOptions("p", "w", List.of(bytes257)));

        // Invalid ttlMs & limit.
        assertThrows(
                IllegalArgumentException.class,
                () -> WorkerHeartbeatOptions.builder("p", "w", List.of("k")).ttlMs(999));
        assertThrows(
                IllegalArgumentException.class,
                () -> WorkerHeartbeatOptions.builder("p", "w", List.of("k")).ttlMs(600_001));
        assertThrows(
                IllegalArgumentException.class, () -> ListWorkersOptions.builder("p").limit(0));
        assertThrows(
                IllegalArgumentException.class, () -> ListWorkersOptions.builder("p").limit(1_001));

        // WorkerPoolOptions validation and defaults.
        WorkerPoolOptions pool = WorkerPoolOptions.builder("render", List.of("a", "b")).build();
        assertEquals(30_000L, pool.effectiveTtlMs());
        assertThrows(
                IllegalArgumentException.class,
                () -> WorkerPoolOptions.builder("render", List.of("a")).worker(bytes257));
    }

    @Test
    void encodesTextCommandsAndDecodesTypedReplies() {
        List<List<Object>> sent = new ArrayList<>();
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            sent.add(List.copyOf(command));
                            String name = String.valueOf(command.get(0));
                            if ("FLOW.WORKER_HEARTBEAT".equals(name)) {
                                return Map.of(
                                        "assigned_partitions",
                                        List.of(
                                                "anime".getBytes(StandardCharsets.UTF_8),
                                                "comic".getBytes(StandardCharsets.UTF_8)),
                                        "epoch",
                                        1798149493704L,
                                        "settling",
                                        false,
                                        "workers",
                                        2L);
                            }
                            if ("FLOW.WORKERS".equals(name)) {
                                return Map.of(
                                        "count",
                                        2L,
                                        "epoch",
                                        1798149493704L,
                                        "settling",
                                        true,
                                        "workers",
                                        List.of(
                                                Map.of(
                                                        "worker",
                                                        "gpu-1".getBytes(StandardCharsets.UTF_8),
                                                        "expires_in_ms",
                                                        29_500L,
                                                        "assigned",
                                                        2L)));
                            }
                            return "OK";
                        });

        WorkerHeartbeatResult beat =
                client.workerHeartbeat(
                        WorkerHeartbeatOptions.builder(
                                        "render", "gpu-1", List.of("anime", "photo", "comic"))
                                .ttlMs(15_000)
                                .build());
        assertEquals(List.of("anime", "comic"), beat.assignedPartitions());
        assertEquals(1798149493704L, beat.epoch());
        assertFalse(beat.settling());
        assertEquals(2L, beat.workers());
        assertEquals(
                List.of(
                        "FLOW.WORKER_HEARTBEAT",
                        "render",
                        "gpu-1",
                        "TTL",
                        15_000L,
                        "PARTITIONS",
                        3,
                        "anime",
                        "photo",
                        "comic"),
                sent.get(0));

        client.workerLeave("render", "gpu-1");
        assertEquals(List.of("FLOW.WORKER_LEAVE", "render", "gpu-1"), sent.get(1));

        WorkerPoolList list =
                client.listWorkers(ListWorkersOptions.builder("render").limit(50).build());
        assertEquals(2L, list.count());
        assertEquals(1798149493704L, list.epoch());
        assertTrue(list.settling());
        assertEquals(List.of(new PoolWorkerInfo("gpu-1", 29_500L, 2L)), list.workers());
        assertEquals(List.of("FLOW.WORKERS", "render", "LIMIT", 50), sent.get(2));
    }

    @Test
    void nativeCapabilityGateRefusesWorkerHeartbeatLocallyOnPre0218Servers() throws Exception {
        WorkerPoolOptions pool = WorkerPoolOptions.builder("render", List.of("p1", "p2")).build();
        List<NativeFrame> sent =
                MockNativeServerSupport.runSession(
                        MockNativeServerSupport.helloMap(true, true, false, false),
                        req -> "OK",
                        client -> {
                            WorkerHeartbeatUnsupportedException beatErr =
                                    assertThrows(
                                            WorkerHeartbeatUnsupportedException.class,
                                            () ->
                                                    client.workerHeartbeat(
                                                            new WorkerHeartbeatOptions(
                                                                    "render",
                                                                    "gpu-1",
                                                                    List.of("p1"))));
                            assertTrue(
                                    beatErr.getMessage().contains("0.2.18"), beatErr.getMessage());

                            assertThrows(
                                    WorkerHeartbeatUnsupportedException.class,
                                    () -> client.workerLeave("render", "gpu-1"));
                            assertThrows(
                                    WorkerHeartbeatUnsupportedException.class,
                                    () -> client.listWorkers("render"));

                            // Workers with workerPool fail fast on start without sending any frame.
                            QueueWorker qw =
                                    new QueueClient(client)
                                            .queue("render")
                                            .worker("gpu-1")
                                            .workerPool(pool);
                            assertThrows(
                                    WorkerHeartbeatUnsupportedException.class,
                                    () -> qw.openSession(job -> "ok"));

                            Workflow wf =
                                    new WorkflowClient(client)
                                            .workflow("render", "queued")
                                            .state("queued", ctx -> Outcomes.complete("ok"));
                            WorkflowWorker ww = wf.worker("gpu-1", null).workerPool(pool);
                            assertThrows(
                                    WorkerHeartbeatUnsupportedException.class, ww::openSession);

                            // Push subscription with workerPool also fails fast locally.
                            ClaimDueOptions claim =
                                    ClaimDueOptions.builder("render", "gpu-1")
                                            .partitionKey("ANY")
                                            .build();
                            assertThrows(
                                    WorkerHeartbeatUnsupportedException.class,
                                    () ->
                                            client.openPushSubscription(
                                                    PushSubscriptionOptions.builder(claim)
                                                            .workerPool(pool)
                                                            .build()));
                        });
        assertEquals(List.of(), sent);
    }

    @Test
    void nativeServerWithCapabilityReceivesOpcodes0x0263To0x0265() throws Exception {
        List<NativeFrame> sent =
                MockNativeServerSupport.runSession(
                        MockNativeServerSupport.helloMap(true, true, true, false),
                        req -> {
                            int op = req.identity().opcode();
                            if (op == NativeProtocol.OP_FLOW_WORKER_HEARTBEAT) {
                                return Map.of(
                                        "assigned_partitions",
                                        List.of("p1"),
                                        "epoch",
                                        1L,
                                        "settling",
                                        false,
                                        "workers",
                                        1L);
                            }
                            if (op == NativeProtocol.OP_FLOW_WORKERS) {
                                return Map.of(
                                        "count",
                                        1L,
                                        "epoch",
                                        1L,
                                        "settling",
                                        false,
                                        "workers",
                                        List.of());
                            }
                            return "OK";
                        },
                        client -> {
                            assertEquals(
                                    List.of("p1"),
                                    client.workerHeartbeat(
                                                    new WorkerHeartbeatOptions(
                                                            "render", "gpu-1", List.of("p1", "p2")))
                                            .assignedPartitions());
                            assertEquals(1L, client.listWorkers("render").count());
                            client.workerLeave("render", "gpu-1");
                        });

        assertEquals(
                List.of(
                        NativeProtocol.OP_FLOW_WORKER_HEARTBEAT,
                        NativeProtocol.OP_FLOW_WORKERS,
                        NativeProtocol.OP_FLOW_WORKER_LEAVE),
                sent.stream().map(frame -> frame.identity().opcode()).toList());
    }

    @Test
    void optInOffByDefaultAndRefusesCombiningWithExplicitPreferPartitions() {
        List<List<Object>> sent = new ArrayList<>();
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            sent.add(List.copyOf(command));
                            return List.of();
                        });

        // Default workers send ZERO heartbeat or leave commands!
        new QueueClient(client).queue("mail").worker("w1").runOnce(job -> "ok");
        Workflow wf =
                new WorkflowClient(client)
                        .workflow("order", "queued")
                        .state("queued", ctx -> Outcomes.complete("ok"));
        wf.worker("w1", null).runOnce();
        assertTrue(
                sent.stream()
                        .noneMatch(
                                cmd ->
                                        "FLOW.WORKER_HEARTBEAT".equals(cmd.get(0))
                                                || "FLOW.WORKER_LEAVE".equals(cmd.get(0))));

        // Mutual exclusion with explicit preferPartitions on QueueWorker, WorkflowWorker, and
        // PushSubscriptionOptions.
        WorkerPoolOptions pool = WorkerPoolOptions.builder("render", List.of("a", "b")).build();
        QueueWorker qw = new QueueClient(client).queue("render").worker("w1");
        assertThrows(
                IllegalArgumentException.class,
                () -> assertNotNull(qw.preferPartitions(List.of("a")).workerPool(pool)));
        assertThrows(
                IllegalArgumentException.class,
                () -> assertNotNull(qw.workerPool(pool).preferPartitions(List.of("a"))));
        assertThrows(
                IllegalArgumentException.class,
                () -> assertNotNull(qw.workerPool(pool).preferPartitions(() -> List.of("a"))));

        WorkflowWorker ww = wf.worker("w1", null);
        assertThrows(
                IllegalArgumentException.class,
                () -> assertNotNull(ww.preferPartitions(List.of("a")).workerPool(pool)));
        assertThrows(
                IllegalArgumentException.class,
                () -> assertNotNull(ww.workerPool(pool).preferPartitions(List.of("a"))));

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PushSubscriptionOptions.builder(
                                        ClaimDueOptions.builder("render", "w1")
                                                .partitionKey("ANY")
                                                .preferPartitions(List.of("a"))
                                                .build())
                                .workerPool(pool)
                                .build());
    }

    @Test
    void settlingRulesPeriodicFailuresSlicingUniqueNamesAndCloseOrder() throws Exception {
        // Slicing formula: Math.min(16, 64 / Math.max(1, preferStates.size()))
        List<String> twenty = IntStream.range(0, 20).mapToObj(i -> "p" + i).toList();
        assertEquals(16, WorkerHeartbeats.sliceAssignedPartitions(twenty, List.of()).size());
        assertEquals(16, WorkerHeartbeats.sliceAssignedPartitions(twenty, List.of("s0")).size());
        assertEquals(
                16,
                WorkerHeartbeats.sliceAssignedPartitions(twenty, List.of("s0", "s1", "s2", "s3"))
                        .size());
        assertEquals(
                12,
                WorkerHeartbeats.sliceAssignedPartitions(
                                twenty, List.of("s0", "s1", "s2", "s3", "s4"))
                        .size());
        assertEquals(
                8,
                WorkerHeartbeats.sliceAssignedPartitions(
                                twenty, IntStream.range(0, 8).mapToObj(i -> "s" + i).toList())
                        .size());
        assertEquals(
                4,
                WorkerHeartbeats.sliceAssignedPartitions(
                                twenty, IntStream.range(0, 16).mapToObj(i -> "s" + i).toList())
                        .size());

        // Unique default worker names per instance when WorkerPoolOptions.worker() is null.
        assertNotEquals(
                WorkerPoolHeartbeat.resolveWorkerName(null, "gpu"),
                WorkerPoolHeartbeat.resolveWorkerName(null, "gpu"));
        assertEquals("fixed", WorkerPoolHeartbeat.resolveWorkerName("fixed", "gpu"));

        // Verify settling rules, periodic error resilience, and clean close ordering:
        // finish held Flow FIRST -> stop heartbeat -> FLOW.WORKER_LEAVE (swallowing leave failure).
        AtomicInteger beatCount = new AtomicInteger();
        List<String> lifecycleEvents = new CopyOnWriteArrayList<>();
        AtomicReference<List<Object>> lastClaim = new AtomicReference<>();
        CountDownLatch thirdBeatDone = new CountDownLatch(1);
        CountDownLatch fourthBeatDone = new CountDownLatch(1);
        AtomicBoolean returnedJob = new AtomicBoolean();

        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            String name = String.valueOf(command.get(0));
                            if ("FLOW.WORKER_HEARTBEAT".equals(name)) {
                                int n = beatCount.incrementAndGet();
                                if (n == 1) {
                                    // Initial beat with settling=true -> no prior partitions, so
                                    // adopt ["p1", "p2"]!
                                    return Map.of(
                                            "assigned_partitions",
                                            List.of("p1", "p2"),
                                            "epoch",
                                            10L,
                                            "settling",
                                            true,
                                            "workers",
                                            1L);
                                }
                                if (n == 2) {
                                    // Second beat still settling=true -> MUST keep prior
                                    // ["p1", "p2"], NOT overwrite with ["p1", "p2", "p3"]!
                                    return Map.of(
                                            "assigned_partitions",
                                            List.of("p1", "p2", "p3"),
                                            "epoch",
                                            10L,
                                            "settling",
                                            true,
                                            "workers",
                                            1L);
                                }
                                if (n == 3) {
                                    // Third beat fails -> claiming MUST continue with ["p1", "p2"]!
                                    thirdBeatDone.countDown();
                                    throw new FerricStoreException("transient heartbeat error");
                                }
                                // Fourth beat settling=false with SAME epoch=10 -> MUST adopt
                                // ["p3"] even though epoch is unchanged!
                                fourthBeatDone.countDown();
                                return Map.of(
                                        "assigned_partitions",
                                        List.of("p3"),
                                        "epoch",
                                        10L,
                                        "settling",
                                        false,
                                        "workers",
                                        2L);
                            }
                            if ("FLOW.CLAIM_DUE".equals(name)) {
                                lastClaim.set(List.copyOf(command));
                                if (returnedJob.compareAndSet(false, true)) {
                                    return List.of(
                                            Map.of(
                                                    "id",
                                                    "job-1",
                                                    "type",
                                                    "render",
                                                    "state",
                                                    "running",
                                                    "run_state",
                                                    "queued",
                                                    "partition_key",
                                                    "p1",
                                                    "lease_token",
                                                    "tok-1",
                                                    "fencing_token",
                                                    1L,
                                                    "version",
                                                    1L));
                                }
                                return List.of();
                            }
                            if ("FLOW.COMPLETE".equals(name)) {
                                lifecycleEvents.add("COMPLETE");
                                return "OK";
                            }
                            if ("FLOW.WORKER_LEAVE".equals(name)) {
                                lifecycleEvents.add("LEAVE");
                                // Simulate leave failure — close MUST swallow it and never fail!
                                throw new FerricStoreException("leave transport glitch");
                            }
                            return "OK";
                        });

        WorkerPoolOptions pool =
                WorkerPoolOptions.builder("render", List.of("p1", "p2", "p3"))
                        .ttlMs(1_000) // periodic every 333ms
                        .build();
        try (QueueWorkerSession session =
                new QueueClient(client)
                        .queue("render")
                        .worker("gpu-1")
                        .partitionKey("ANY")
                        .workerPool(pool)
                        .openSession(job -> "done")) {
            // Poll 1: uses initial ["p1", "p2"] and completes job-1.
            assertEquals(1, session.runOnce().completed());
            assertEquals(
                    List.of("PREFER_PARTITIONS", 2, "p1", "p2"),
                    tailFrom(lastClaim.get(), "PREFER_PARTITIONS"));

            // Wait for beat 2 (settling=true) and beat 3 (failed).
            assertTrue(thirdBeatDone.await(5, TimeUnit.SECONDS));
            Thread.sleep(60L);
            session.runOnce();
            // Still ["p1", "p2"] despite settling=true answer and failed beat 3!
            assertEquals(
                    List.of("PREFER_PARTITIONS", 2, "p1", "p2"),
                    tailFrom(lastClaim.get(), "PREFER_PARTITIONS"));

            // Wait for beat 4 (settling=false, SAME epoch=10 -> adopts ["p3"]!).
            assertTrue(fourthBeatDone.await(5, TimeUnit.SECONDS));
            Thread.sleep(60L);
            session.runOnce();
            assertEquals(
                    List.of("PREFER_PARTITIONS", 1, "p3"),
                    tailFrom(lastClaim.get(), "PREFER_PARTITIONS"));
        }

        // Complete happened BEFORE leave, and leave error was swallowed cleanly!
        assertEquals(List.of("COMPLETE", "LEAVE"), lifecycleEvents);
    }

    @Test
    void workflowWorkerAsyncUsesWorkerPoolAndLeavesOnCompletion() throws Exception {
        List<String> commands = new CopyOnWriteArrayList<>();
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            String name = String.valueOf(command.get(0));
                            commands.add(name);
                            if ("FLOW.WORKER_HEARTBEAT".equals(name)) {
                                return Map.of(
                                        "assigned_partitions",
                                        List.of("p2"),
                                        "epoch",
                                        1L,
                                        "settling",
                                        false,
                                        "workers",
                                        1L);
                            }
                            if ("FLOW.CLAIM_DUE".equals(name)) {
                                assertTrue(command.contains("PREFER_PARTITIONS"));
                                return List.of();
                            }
                            return "OK";
                        });

        Workflow wf =
                new WorkflowClient(client)
                        .workflow("render", "draw")
                        .stateAsync(
                                "draw",
                                ctx ->
                                        java.util.concurrent.CompletableFuture.completedFuture(
                                                Outcomes.complete("ok")));
        int handled =
                wf.worker("gpu-1", List.of("draw"))
                        .workerPool(
                                WorkerPoolOptions.builder("render", List.of("p1", "p2")).build())
                        .runOnceAsync(ForkJoinPool.commonPool())
                        .get(5, TimeUnit.SECONDS);
        assertEquals(0, handled);
        assertEquals(
                List.of("FLOW.WORKER_HEARTBEAT", "FLOW.CLAIM_DUE", "FLOW.WORKER_LEAVE"), commands);
    }

    @Test
    void pushSubscriptionMakeBeforeBreakRotationPreservesInFlightFlows() throws Exception {
        List<String> sequence = new CopyOnWriteArrayList<>();
        CountDownLatch replacementSubscribed = new CountDownLatch(1);
        CountDownLatch oldUnsubscribed = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();

        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () ->
                                    servePushRotationServer(
                                            server,
                                            sequence,
                                            replacementSubscribed,
                                            oldUnsubscribed));

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                ClaimDueOptions claim =
                        ClaimDueOptions.builder("render", "gpu-1").partitionKey("ANY").build();
                WorkerPoolOptions pool =
                        WorkerPoolOptions.builder("render", List.of("p1", "p2"))
                                .ttlMs(1_000)
                                .worker("gpu-1")
                                .build();
                List<String> receivedIds = new ArrayList<>();
                try (FlowPushSubscription sub =
                        client.openPushSubscription(
                                PushSubscriptionOptions.builder(claim)
                                        .initialCredits(2)
                                        .maxBatch(2)
                                        .workerPool(pool)
                                        .build())) {
                    assertTrue(
                            replacementSubscribed.await(5, TimeUnit.SECONDS),
                            "expected replacement subscribe");
                    // Wait briefly until active id swaps to 2; old sub 1 still has 1 credit left so
                    // it must stay open (NOT unsubscribed yet!).
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (sub.id() != 2L && System.nanoTime() < deadline) {
                        Thread.sleep(10L);
                    }
                    assertEquals(2L, sub.id());
                    assertFalse(
                            sequence.contains("UNSUBSCRIBE:1"),
                            "old sub must not unsubscribe while remaining credits > 0: "
                                    + sequence);

                    // Granting 1 credit goes to active sub 2; server delivers on sub 2 AND delivers
                    // the final remaining credit on draining sub 1, triggering async UNSUBSCRIBE:1.
                    sub.grantCredits(1);
                    assertTrue(
                            oldUnsubscribed.await(5, TimeUnit.SECONDS),
                            "expected old sub 1 to unsubscribe once drained: " + sequence);
                    while (receivedIds.size() < 3) {
                        List<ClaimedItem> batch = sub.nextBatch(Duration.ofSeconds(3));
                        assertNotNull(batch, "missing delivered batches; got " + receivedIds);
                        batch.forEach(item -> receivedIds.add(item.id()));
                    }
                }
                assertTrue(receivedIds.contains("flow-old-1"), receivedIds.toString());
                assertTrue(receivedIds.contains("flow-inflight-old"), receivedIds.toString());
                assertTrue(receivedIds.contains("flow-new-2"), receivedIds.toString());
            }
            served.get(5, TimeUnit.SECONDS);

            // Replacement subscribed with 0 credits, grants went to sub 2, old sub 1 unsubscribed
            // only after draining its remaining credit, then sub 2 unsubscribed before LEAVE.
            assertEquals(
                    List.of(
                            "SUBSCRIBE:1:2",
                            "SUBSCRIBE:2:0",
                            "CREDIT:2:1",
                            "UNSUBSCRIBE:1",
                            "UNSUBSCRIBE:2",
                            "LEAVE"),
                    sequence);
        } finally {
            tasks.shutdownNow();
        }
    }

    private static Void servePushRotationServer(
            ServerSocket server,
            List<String> sequence,
            CountDownLatch replacementSubscribed,
            CountDownLatch oldUnsubscribed)
            throws IOException {
        try (Socket socket = server.accept()) {
            MockNativeServerSupport.writeResponse(
                    socket,
                    MockNativeServerSupport.readRequest(socket).identity(),
                    0,
                    NativeProtocol.STATUS_OK,
                    MockNativeServerSupport.helloMap(true, true, true, false));
            int beats = 0;
            long firstSubId = -1L;
            try {
                while (true) {
                    NativeFrame req = MockNativeServerSupport.readRequest(socket);
                    int op = req.identity().opcode();
                    if (op == NativeProtocol.OP_FLOW_WORKER_HEARTBEAT) {
                        beats++;
                        List<String> assigned = beats == 1 ? List.of("p1") : List.of("p2");
                        MockNativeServerSupport.writeResponse(
                                socket,
                                req.identity(),
                                0,
                                NativeProtocol.STATUS_OK,
                                Map.of(
                                        "assigned_partitions",
                                        assigned,
                                        "epoch",
                                        (long) beats,
                                        "settling",
                                        false,
                                        "workers",
                                        2L));
                    } else if (op == NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE) {
                        long subId = MockNativeServerSupport.readLong(req.body(), 1);
                        int initialCredits = MockNativeServerSupport.readInt(req.body(), 9);
                        sequence.add("SUBSCRIBE:" + subId + ":" + initialCredits);
                        MockNativeServerSupport.writeResponse(
                                socket, req.identity(), 0, NativeProtocol.STATUS_OK, "OK");
                        if (firstSubId < 0) {
                            firstSubId = subId;
                            MockNativeServerSupport.writePushJobsBatch(
                                    socket,
                                    firstSubId,
                                    List.of(new ClaimedItem("flow-old-1", "tok-1", 1L, "p1")));
                        } else {
                            replacementSubscribed.countDown();
                        }
                    } else if (op == NativeProtocol.OP_FLOW_PUSH_CREDIT) {
                        long subId = MockNativeServerSupport.readLong(req.body(), 1);
                        int grant = MockNativeServerSupport.readInt(req.body(), 9);
                        sequence.add("CREDIT:" + subId + ":" + grant);
                        MockNativeServerSupport.writeResponse(
                                socket, req.identity(), 0, NativeProtocol.STATUS_OK, "OK");
                        MockNativeServerSupport.writePushJobsBatch(
                                socket,
                                subId,
                                List.of(new ClaimedItem("flow-new-2", "tok-2", 1L, "p2")));
                        // Deliver the final remaining credit on draining sub 1.
                        MockNativeServerSupport.writePushJobsBatch(
                                socket,
                                firstSubId,
                                List.of(new ClaimedItem("flow-inflight-old", "tok-3", 1L, "p1")));
                    } else if (op == NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE) {
                        long subId = MockNativeServerSupport.readLong(req.body(), 1);
                        sequence.add("UNSUBSCRIBE:" + subId);
                        MockNativeServerSupport.writeResponse(
                                socket, req.identity(), 0, NativeProtocol.STATUS_OK, "OK");
                        if (subId == firstSubId) {
                            oldUnsubscribed.countDown();
                        }
                    } else if (op == NativeProtocol.OP_FLOW_WORKER_LEAVE) {
                        sequence.add("LEAVE");
                        MockNativeServerSupport.writeResponse(
                                socket, req.identity(), 0, NativeProtocol.STATUS_OK, "OK");
                    } else {
                        MockNativeServerSupport.writeResponse(
                                socket, req.identity(), 0, NativeProtocol.STATUS_OK, "OK");
                    }
                }
            } catch (EOFException ignored) {
                // Client closed cleanly.
            }
        }
        return null;
    }

    @Test
    void periodicBeatAndListenerSurviveNonFerricStoreRuntimeExceptions() throws Exception {
        AtomicInteger beatCount = new AtomicInteger();
        CountDownLatch thirdBeatFired = new CountDownLatch(1);
        CountDownLatch fourthBeatFired = new CountDownLatch(1);
        AtomicBoolean threwFromListener = new AtomicBoolean();
        WarningCaptureHandler capture = new WarningCaptureHandler();
        HEARTBEAT_LOGGER.addHandler(capture);
        try {
            FerricStoreClient client =
                    FerricStoreClient.fromExecutor(
                            command -> {
                                String name = String.valueOf(command.get(0));
                                if ("FLOW.WORKER_HEARTBEAT".equals(name)) {
                                    int n = beatCount.incrementAndGet();
                                    if (n == 1) {
                                        return Map.of(
                                                "assigned_partitions",
                                                List.of("p1"),
                                                "epoch",
                                                1L,
                                                "settling",
                                                false,
                                                "workers",
                                                1L);
                                    }
                                    if (n == 2) {
                                        throw new IllegalStateException(
                                                "unexpected non-FerricStore runtime failure");
                                    }
                                    if (n == 3) {
                                        thirdBeatFired.countDown();
                                        return Map.of(
                                                "assigned_partitions",
                                                List.of("p2"),
                                                "epoch",
                                                2L,
                                                "settling",
                                                false,
                                                "workers",
                                                1L);
                                    }
                                    return Map.of(
                                            "assigned_partitions",
                                            List.of("p3"),
                                            "epoch",
                                            3L,
                                            "settling",
                                            false,
                                            "workers",
                                            1L);
                                }
                                return "OK";
                            });

            WorkerPoolOptions pool =
                    WorkerPoolOptions.builder("render", List.of("p1", "p2", "p3"))
                            .ttlMs(1_000) // periodic every 333ms
                            .build();
            try (WorkerPoolHeartbeat heartbeat =
                    WorkerPoolHeartbeat.start(
                            client,
                            pool,
                            "gpu",
                            assigned -> {
                                if (threwFromListener.compareAndSet(false, true)) {
                                    throw new IllegalArgumentException(
                                            "unexpected listener runtime failure");
                                }
                                if (List.of("p3").equals(assigned)) {
                                    fourthBeatFired.countDown();
                                }
                            })) {
                assertTrue(
                        thirdBeatFired.await(3, TimeUnit.SECONDS),
                        "heartbeat #3 must still fire after non-FerricStore RuntimeException on beat #2");
                assertTrue(
                        fourthBeatFired.await(3, TimeUnit.SECONDS),
                        "heartbeat #4 must still fire after non-FerricStore RuntimeException in listener");
                assertEquals(List.of("p3"), heartbeat.assignedPartitions(List.of()));
            }

            assertTrue(
                    capture.warnings.stream()
                            .anyMatch(
                                    record ->
                                            record.getMessage().contains("pool=render")
                                                    && record.getThrown()
                                                            instanceof IllegalStateException),
                    "expected WARNING log for periodicBeat failure, got: " + capture.warnings);
            assertTrue(
                    capture.warnings.stream()
                            .anyMatch(
                                    record ->
                                            record.getMessage().contains("pool=render")
                                                    && record.getThrown()
                                                            instanceof IllegalArgumentException),
                    "expected WARNING log for listener failure, got: " + capture.warnings);
        } finally {
            HEARTBEAT_LOGGER.removeHandler(capture);
        }
    }

    @Test
    void resolveWorkerNameHandlesExplicitBlankAndMultibyteUtf8Prefix() {
        assertEquals("explicit-name", WorkerPoolHeartbeat.resolveWorkerName("explicit-name", "w"));
        String fromNull = WorkerPoolHeartbeat.resolveWorkerName(null, null);
        assertTrue(fromNull.startsWith("worker-"), fromNull);
        String fromBlank = WorkerPoolHeartbeat.resolveWorkerName(null, "   ");
        assertTrue(fromBlank.startsWith("worker-"), fromBlank);
        assertNotEquals(fromNull, fromBlank);

        // 100 4-byte emoji (400 UTF-8 bytes) must truncate cleanly on a code-point boundary.
        String emojiPrefix = "\uD83D\uDE80".repeat(100);
        String resolved = WorkerPoolHeartbeat.resolveWorkerName(null, emojiPrefix);
        byte[] utf8 = resolved.getBytes(StandardCharsets.UTF_8);
        assertTrue(
                utf8.length <= WorkerHeartbeatOptions.MAX_NAME_BYTES,
                "expected <= 256 UTF-8 bytes, got " + utf8.length);
        assertEquals(resolved, new String(utf8, StandardCharsets.UTF_8));
        // Must not leave an unpaired high surrogate before the UUID suffix.
        int index = 0;
        while (index < resolved.length()) {
            char ch = resolved.charAt(index);
            if (Character.isHighSurrogate(ch)) {
                assertTrue(
                        index + 1 < resolved.length()
                                && Character.isLowSurrogate(resolved.charAt(index + 1)));
                index += 2;
            } else {
                assertFalse(Character.isLowSurrogate(ch));
                index++;
            }
        }
    }

    private static List<Object> tailFrom(List<Object> command, String token) {
        int start = command.indexOf(token);
        return start < 0 ? List.of() : command.subList(start, command.size());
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
}
