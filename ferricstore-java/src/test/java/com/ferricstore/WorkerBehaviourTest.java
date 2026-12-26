package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a worker sends for each outcome, how it keeps a Flow, and how it waits for one. */
@Timeout(20)
@SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops") // a loop here is a list of cases
final class WorkerBehaviourTest {
    private final ExecutorService threads = Executors.newCachedThreadPool();

    @AfterEach
    void stopThreads() {
        threads.shutdownNow();
    }

    // Outcomes

    @Test
    void aQueueWorkerRetriesAtTheTimeTheHandlerAskedFor() {
        Server server = new Server(flow("a", "queued"));

        queue(server).runOnce(job -> new RetryOutcome("busy", null, 1_900_000_000_000L));

        assertEquals(1_900_000_000_000L, server.option("FLOW.RETRY", "RUN_AT"));
    }

    @Test
    void anOutcomeKeepsTheFlowAsLongAsItSays() {
        Server server = new Server(flow("a", "queued"), flow("b", "queued"));

        queue(server)
                .runOnce(
                        job ->
                                "a".equals(job.id())
                                        ? new CompleteOutcome("sent", null, 60_000L)
                                        : new FailOutcome("no address", null, 70_000L));

        assertEquals(60_000L, server.option("FLOW.COMPLETE", "TTL"));
        assertEquals(70_000L, server.option("FLOW.FAIL", "TTL"));
    }

    @Test
    void aWorkflowOutcomeKeepsTheFlowAsLongAsItSays() throws Exception {
        for (boolean async : List.of(false, true)) {
            Server server = new Server(flow("a", "paid"));
            Workflow order =
                    workflow(server, ctx -> new CompleteOutcome("shipped", null, 60_000L), "paid");

            runOnce(order.worker("w", null), async);

            assertEquals(60_000L, server.option("FLOW.COMPLETE", "TTL"));
        }
    }

    @Test
    void aChildGetsThePayloadAsItIs() {
        for (String partition : new String[] {null, "eu"}) {
            Server server = new Server(flow("a", "paid"));
            ChildSpec child =
                    new ChildSpec("a:small", "resize", Map.of("size", "small"), partition);
            Workflow order =
                    workflow(
                            server,
                            ctx ->
                                    WaitForChildrenOutcome.builder(
                                                    List.of(child), "waiting", "done", "broken")
                                            .build(),
                            "paid");

            order.worker("w", null).runOnce();

            List<Object> spawn = server.call("FLOW.SPAWN_CHILDREN");
            assertTrue(spawn.stream().anyMatch(WorkerBehaviourTest::isSmall), spawn.toString());
        }
    }

    private static boolean isSmall(Object argument) {
        if (argument instanceof Map<?, ?> child) {
            return isSmall(child.get("payload"));
        }
        return argument instanceof byte[] bytes
                && "{\"size\":\"small\"}".equals(Resp.string(bytes));
    }

    @Test
    void aChildGetsPerChildAndSharedValuesWithoutDoubleEncoding() {
        for (Codec codec : List.of(new JsonCodec(), new RawCodec())) {
            Server server = new Server(flow("a", "paid"));
            FerricStoreClient client = FerricStoreClient.fromExecutor(server, codec);
            ChildSpec child =
                    new ChildSpec(
                            "a:small",
                            "resize",
                            Map.of("size", "small"),
                            null,
                            Map.of("label", "small"),
                            Map.of());
            Workflow order = new Workflow(client, "order", "paid");
            order.state(
                    "paid",
                    ctx ->
                            WaitForChildrenOutcome.builder(
                                            List.of(child), "waiting", "done", "broken")
                                    .values(Map.of("shared", "ok"))
                                    .build());

            assertEquals(1, order.worker("w", null).runOnce());

            List<Object> spawn = server.call("FLOW.SPAWN_CHILDREN");
            assertTrue(spawn.contains("ITEMS_EXT"), spawn.toString());
            String expectedLabel = codec instanceof JsonCodec ? "\"small\"" : "small";
            String expectedShared = codec instanceof JsonCodec ? "\"ok\"" : "ok";
            assertEquals(expectedLabel, valueAfter(spawn, "label"), spawn.toString());
            assertEquals(expectedShared, valueAfter(spawn, "shared"), spawn.toString());
        }
    }

    @Test
    void aChildWithPerChildAndSharedValuesWorksWithBytesOnlyCodec() {
        for (String partition : new String[] {null, "eu"}) {
            Server server = new Server(flow("a", "paid"));
            FerricStoreClient client = FerricStoreClient.fromExecutor(server, new BytesOnly());
            byte[] payload = "small".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            byte[] own = "own-val".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            byte[] shared = "shared-val".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            ChildSpec child =
                    new ChildSpec(
                            "a:small", "resize", payload, partition, Map.of("own", own), Map.of());
            Workflow order = new Workflow(client, "order", "paid");
            order.state(
                    "paid",
                    ctx ->
                            WaitForChildrenOutcome.builder(
                                            List.of(child), "waiting", "done", "broken")
                                    .values(Map.of("shared", shared))
                                    .build());

            assertEquals(1, order.worker("w", null).runOnce());

            List<Object> spawn = server.call("FLOW.SPAWN_CHILDREN");
            if (partition == null) {
                assertEquals("own-val", valueAfter(spawn, "own"), spawn.toString());
                assertEquals("shared-val", valueAfter(spawn, "shared"), spawn.toString());
            } else {
                Map<?, ?> item =
                        spawn.stream()
                                .filter(Map.class::isInstance)
                                .map(Map.class::cast)
                                .findFirst()
                                .orElseThrow();
                Map<?, ?> values = (Map<?, ?>) item.get("values");
                assertEquals("own-val", Resp.string(values.get("own")));
                assertEquals("shared-val", Resp.string(values.get("shared")));
            }
        }
    }

    @Test
    void anUnstorableSharedChildValueFailsTheFlowAndNotTheWorker() throws Exception {
        for (boolean async : List.of(false, true)) {
            Server server = new Server(flow("a", "paid"));
            ChildSpec child = new ChildSpec("a:small", "resize", Map.of("size", "small"));
            Workflow order =
                    workflow(
                            server,
                            ctx ->
                                    WaitForChildrenOutcome.builder(
                                                    List.of(child), "waiting", "done", "broken")
                                            .values(Map.of("bad", new Unstorable()))
                                            .build(),
                            "paid");

            assertEquals(1, runOnce(order.worker("w", null), async));

            assertEquals(0, server.count("FLOW.SPAWN_CHILDREN"));
            assertEquals(1, server.count("FLOW.FAIL"));
            assertTrue(server.text("FLOW.FAIL", "ERROR").contains("cannot be stored"));
        }
    }

    private static String valueAfter(List<Object> command, String key) {
        int index = command.indexOf(key);
        assertTrue(index >= 0 && index + 1 < command.size(), command.toString());
        return Resp.string(command.get(index + 1));
    }

    @Test
    void aHandlerThatReturnsNothingFailsItsFlow() throws Exception {
        for (boolean async : List.of(false, true)) {
            Server server = new Server(flow("a", "paid"));
            Workflow order = workflow(server, ctx -> null, "paid");

            assertEquals(1, runOnce(order.worker("w", null), async));

            assertEquals(1, server.count("FLOW.FAIL"));
            assertTrue(server.text("FLOW.FAIL", "ERROR").contains("returned null"));
        }
    }

    @Test
    void aResultThatCannotBeStoredFailsTheFlowAndNotTheWorker() throws Exception {
        Server jobs = new Server(flow("a", "queued"), flow("b", "queued"));
        QueueWorkerResult result =
                queue(jobs).runOnce(job -> "a".equals(job.id()) ? new Unstorable() : "sent");
        assertEquals(new QueueWorkerResult(2, 1, 0, 1), result);
        assertTrue(jobs.text("FLOW.FAIL", "ERROR").contains("cannot be stored"));

        for (boolean async : List.of(false, true)) {
            Server server = new Server(flow("a", "paid"));
            Workflow order = workflow(server, ctx -> Outcomes.complete(new Unstorable()), "paid");
            assertEquals(1, runOnce(order.worker("w", null), async));
            assertTrue(server.text("FLOW.FAIL", "ERROR").contains("cannot be stored"));
        }
    }

    @Test
    void anOversizedOutcomeFrameFailsOnlyThatFlowAndKeepsTheWorkerRunning() throws Exception {
        Server jobs = new Server(flow("a", "queued"), flow("b", "queued"));
        jobs.rejectFlowOutcome = "a";
        QueueWorkerResult result = queue(jobs).runOnce(job -> "payload-" + job.id());
        assertEquals(new QueueWorkerResult(2, 1, 0, 1), result);
        assertEquals(1, jobs.count("FLOW.FAIL"));
        assertTrue(jobs.text("FLOW.FAIL", "ERROR").contains("cannot be stored"));
        assertEquals(2, jobs.count("FLOW.COMPLETE")); // a refused locally + b succeeded

        for (boolean async : List.of(false, true)) {
            Server server = new Server(flow("a", "paid"), flow("b", "paid"));
            server.rejectFlowOutcome = "a";
            Workflow order =
                    workflow(
                            server,
                            ctx ->
                                    "a".equals(ctx.id())
                                            ? Outcomes.transition("next", "huge")
                                            : Outcomes.complete("ok"),
                            "paid");
            assertEquals(2, runOnce(order.worker("w", null), async));
            assertEquals(1, server.count("FLOW.FAIL"));
            assertTrue(server.text("FLOW.FAIL", "ERROR").contains("cannot be stored"));
            assertEquals(1, server.count("FLOW.COMPLETE"));
        }
    }

    @Test
    void anExceptionIsKeptWithItsMessageAlsoWhenTheCodecTakesOnlyBytes() {
        Codec bytesOnly = new BytesOnly();
        Server server = new Server(flow("a", "queued"));
        FerricStoreClient client = FerricStoreClient.fromExecutor(server, bytesOnly);

        QueueWorkerResult result =
                new Queue(client, "email", "queued")
                        .worker("w")
                        .runOnce(
                                job -> {
                                    throw new IllegalStateException("no route");
                                });

        assertEquals(new QueueWorkerResult(1, 0, 1, 0), result);
        assertTrue(server.text("FLOW.RETRY", "ERROR").contains("no route"));
    }

    // Releases

    @Test
    void aReleasedJobIsNotTakenAgainInTheSamePoll() {
        Server server = new Server(flow("a", "queued"));
        server.releasedComeBack = true;

        QueueWorkerResult result = queue(server).batchSize(50).runOnce(job -> Outcomes.release());

        assertEquals(new QueueWorkerResult(1, 0, 0, 0, 1), result);
        assertEquals(1, server.count("FLOW.RELEASE"));
    }

    @Test
    void aReleasedFlowIsNotTakenAgainInTheSamePoll() throws Exception {
        for (boolean async : List.of(false, true)) {
            Server server = new Server(flow("a", "paid"));
            server.releasedComeBack = true;
            Workflow order = workflow(server, ctx -> Outcomes.release(), "paid");

            assertEquals(1, runOnce(order.worker("w", null).batchSize(50), async));

            assertEquals(1, server.count("FLOW.RELEASE"));
        }
    }

    @Test
    void aReleasedFlowWithZeroRunAtIsNotTakenAgainInTheSamePoll() throws Exception {
        Server queueServer = new Server(flow("a", "queued"));
        queueServer.releasedComeBack = true;
        QueueWorkerResult queueResult =
                queue(queueServer).batchSize(50).runOnce(job -> new ReleaseOutcome("busy", 0L));
        assertEquals(new QueueWorkerResult(1, 0, 0, 0, 1), queueResult);
        assertEquals(1, queueServer.count("FLOW.RELEASE"));

        for (boolean async : List.of(false, true)) {
            Server server = new Server(flow("a", "paid"));
            server.releasedComeBack = true;
            Workflow order = workflow(server, ctx -> new ReleaseOutcome("busy", 0L), "paid");

            assertEquals(1, runOnce(order.worker("w", null).batchSize(50), async));

            assertEquals(1, server.count("FLOW.RELEASE"));
        }
    }

    // Leases

    @Test
    void aWorkerAsksForItsLease() {
        Server server = new Server(flow("a", "queued"));

        queue(server).leaseMs(90_000).runOnce(job -> "sent");

        assertEquals(90_000L, server.option("FLOW.CLAIM_DUE", "LEASE_MS"));
    }

    @Test
    void aLeaseIsRenewedForAsLongAsTheHandlerRuns() throws Exception {
        for (boolean async : List.of(false, true)) {
            Server server = new Server(flow("a", "paid"));
            Workflow order =
                    workflow(
                            server,
                            ctx -> {
                                server.awaitCount("FLOW.EXTEND_LEASE", 3);
                                return Outcomes.complete("shipped");
                            },
                            "paid");

            runOnce(order.worker("w", null).leaseMs(90), async);

            assertEquals(90L, server.option("FLOW.EXTEND_LEASE", "LEASE_MS"));
            assertEquals("lease-a", server.call("FLOW.EXTEND_LEASE").get(2));
            assertRenewalsHaveEnded(server);
        }
    }

    @Test
    void aJobIsRenewedForAsLongAsItsHandlerRuns() throws Exception {
        Server server = new Server(flow("a", "queued"));

        queue(server)
                .leaseMs(90)
                .runOnce(
                        job -> {
                            server.awaitCount("FLOW.EXTEND_LEASE", 3);
                            return "sent";
                        });

        assertEquals(1, server.count("FLOW.COMPLETE"));
        assertRenewalsHaveEnded(server);
    }

    @Test
    void renewalCanBeTurnedOff() {
        Server server = new Server(flow("a", "queued"));

        queue(server)
                .leaseMs(30)
                .leaseRenewal(false)
                .runOnce(
                        job -> {
                            Thread.sleep(100);
                            return "sent";
                        });

        assertEquals(0, server.count("FLOW.EXTEND_LEASE"));
    }

    @Test
    void renewalUsesTheTokensOfTheLastStep() throws Exception {
        Server server = new Server(flow("a", "paid"));
        Workflow order =
                workflow(
                        server,
                        ctx -> {
                            ctx.step("charge", () -> "paid", "shipping", String.class);
                            server.awaitRenewalWith("renewed-a");
                            return Outcomes.complete("shipped");
                        },
                        "paid");

        order.worker("w", null).leaseMs(90).runOnce();

        assertEquals("renewed-a", server.call("FLOW.COMPLETE").get(2));
    }

    @Test
    void aLongerStepOrAdvanceLeaseIsKeptByBackgroundRenewal() throws Exception {
        for (boolean async : List.of(false, true)) {
            Server stepServer = new Server(flow("a", "paid"));
            DurableStepOptions longer = DurableStepOptions.builder().leaseMs(180).build();
            Workflow stepWorkflow =
                    workflow(
                            stepServer,
                            ctx -> {
                                ctx.step("charge", () -> "paid", "shipping", String.class, longer);
                                stepServer.awaitRenewalWith("renewed-a");
                                return Outcomes.complete("shipped");
                            },
                            "paid");

            runOnce(stepWorkflow.worker("w", null).leaseMs(60), async);

            List<Object> stepRenewal =
                    stepServer.calls("FLOW.EXTEND_LEASE").stream()
                            .filter(call -> "renewed-a".equals(call.get(2)))
                            .findFirst()
                            .orElseThrow();
            assertEquals(
                    180L,
                    ((Number) stepRenewal.get(stepRenewal.indexOf("LEASE_MS") + 1)).longValue());

            Server advanceServer = new Server(flow("a", "paid"));
            Workflow advanceWorkflow =
                    workflow(
                            advanceServer,
                            ctx -> {
                                ctx.advance(
                                        "shipping",
                                        DurableStepOptions.builder().leaseMs(600_000).build());
                                Thread.sleep(150);
                                return Outcomes.complete("shipped");
                            },
                            "paid");

            runOnce(advanceWorkflow.worker("w", null).leaseMs(60), async);

            assertTrue(
                    advanceServer.calls("FLOW.EXTEND_LEASE").stream()
                            .noneMatch(
                                    call ->
                                            "renewed-a".equals(call.get(2))
                                                    && ((Number)
                                                                            call.get(
                                                                                    call.indexOf(
                                                                                                    "LEASE_MS")
                                                                                            + 1))
                                                                    .longValue()
                                                            == 60L),
                    advanceServer.calls("FLOW.EXTEND_LEASE").toString());
        }
    }

    @Test
    void aShorterStepOrAdvanceLeaseReschedulesRenewalPromptly() throws Exception {
        for (boolean async : List.of(false, true)) {
            Server server = new Server(flow("a", "paid"));
            DurableStepOptions shorter = DurableStepOptions.builder().leaseMs(90).build();
            Workflow order =
                    workflow(
                            server,
                            ctx -> {
                                ctx.advance("shipping", shorter);
                                server.awaitRenewalWith("renewed-a");
                                return Outcomes.complete("shipped");
                            },
                            "paid");

            runOnce(order.worker("w", null).leaseMs(30_000), async);

            List<Object> renewal =
                    server.calls("FLOW.EXTEND_LEASE").stream()
                            .filter(call -> "renewed-a".equals(call.get(2)))
                            .findFirst()
                            .orElseThrow();
            assertEquals(90L, ((Number) renewal.get(renewal.indexOf("LEASE_MS") + 1)).longValue());
        }
    }

    @Test
    void manualExtendLeaseUpdatesBackgroundRenewalLeaseMs() throws Exception {
        Server server = new Server(flow("a", "paid"));
        Workflow order =
                workflow(
                        server,
                        ctx -> {
                            ClaimedItem held = ctx.claim();
                            ctx.client()
                                    .extendLease(
                                            held.id(),
                                            held.leaseToken(),
                                            held.fencingToken(),
                                            90,
                                            held.partitionKey());
                            server.awaitCount("FLOW.EXTEND_LEASE", 2);
                            return Outcomes.complete("shipped");
                        },
                        "paid");

        order.worker("w", null).leaseMs(30_000).runOnce();

        List<Object> background = server.calls("FLOW.EXTEND_LEASE").get(1);
        assertEquals(
                90L, ((Number) background.get(background.indexOf("LEASE_MS") + 1)).longValue());
    }

    @Test
    void leaseRenewalRecoversFromClaimSupplierExceptionAndNullLeaseToken() throws Exception {
        Server server = new Server(flow("a", "queued"));
        FerricStoreClient client = FerricStoreClient.fromExecutor(server, new JsonCodec());
        java.util.concurrent.atomic.AtomicInteger calls =
                new java.util.concurrent.atomic.AtomicInteger();
        try (LeaseRenewal renewal =
                LeaseRenewal.start(
                        client,
                        30,
                        () -> {
                            if (calls.incrementAndGet() == 1) {
                                throw new IllegalStateException("transient supplier failure");
                            }
                            return new ClaimedItem("a", "lease-a", 1L, "p1");
                        })) {
            server.awaitCount("FLOW.EXTEND_LEASE", 1);
            assertFalse(renewal.isClosed());
        }

        Server staleServer = new Server(flow("a", "queued"));
        FerricStoreClient staleClient =
                FerricStoreClient.fromExecutor(staleServer, new JsonCodec());
        try (LeaseRenewal renewal =
                LeaseRenewal.start(
                        staleClient, 60_000, () -> new ClaimedItem("a", "lease-a", 1L, "p1"))) {
            StaleLeaseException stale = new StaleLeaseException("ERR stale flow lease", null);
            renewal.answered(null, stale);
            assertFalse(renewal.isClosed());
            renewal.answered(null, stale);
            assertTrue(renewal.isClosed());
        }
    }

    @Test
    void aBlockingCustomExecutorDoesNotStarveOtherLeaseRenewals() throws Exception {
        java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        FerricStoreClient slowClient =
                FerricStoreClient.fromExecutor(
                        args -> {
                            started.countDown();
                            try {
                                if (!release.await(5, TimeUnit.SECONDS)) {
                                    return "TIMEOUT";
                                }
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                            return "OK";
                        },
                        new JsonCodec());
        Server fastServer = new Server(flow("b", "queued"));
        FerricStoreClient fastClient = FerricStoreClient.fromExecutor(fastServer, new JsonCodec());
        try (LeaseRenewal slow =
                        LeaseRenewal.start(
                                slowClient, 30, () -> new ClaimedItem("a", "lease-a", 1L, "p1"));
                LeaseRenewal fast =
                        LeaseRenewal.start(
                                fastClient, 30, () -> new ClaimedItem("b", "lease-b", 1L, "p1"))) {
            assertTrue(started.await(5, TimeUnit.SECONDS));
            fastServer.awaitCount("FLOW.EXTEND_LEASE", 2);
            assertTrue(fastServer.count("FLOW.EXTEND_LEASE") >= 2);
            assertFalse(slow.isClosed());
            assertFalse(fast.isClosed());
        } finally {
            release.countDown();
        }
    }

    @Test
    void renewalGoesOnAfterAFailureAndEndsWhenTheLeaseIsGone() throws Exception {
        Server server = new Server(flow("a", "queued"));
        server.renewal =
                asked ->
                        asked == 1
                                ? new NativeProtocolException("connection lost")
                                : new StaleLeaseException("ERR stale flow lease", null);

        queue(server)
                .leaseMs(60)
                .runOnce(
                        job -> {
                            server.awaitCount("FLOW.EXTEND_LEASE", 3);
                            Thread.sleep(150);
                            return "sent";
                        });

        assertEquals(3, server.count("FLOW.EXTEND_LEASE"));
    }

    @Test
    void aDrainedJobIsNoLongerRenewed() throws Exception {
        Server server = new Server(flow("a", "queued"));
        QueueWorkerSession session =
                queue(server)
                        .leaseMs(60)
                        .openSession(
                                job -> {
                                    Thread.sleep(15_000);
                                    return "late";
                                });
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        server.awaitCount("FLOW.EXTEND_LEASE", 1);

        session.drain(java.time.Duration.ZERO);

        poll.get(10, TimeUnit.SECONDS);
        assertEquals(1, server.count("FLOW.RELEASE") + server.count("FLOW.RELEASE_MANY"));
        assertRenewalsHaveEnded(server);
    }

    // Waiting

    @Test
    void aWorkerDoesNotWaitUnlessAsked() {
        Server server = new Server();

        queue(server).runOnce(job -> "sent");

        assertFalse(server.call("FLOW.CLAIM_DUE").contains("BLOCK"));
    }

    @Test
    void aQueueWorkerWaitsForAJob() {
        Server server = new Server();
        server.arrivesWhileWaiting = flow("late", "queued");

        QueueWorkerResult result = queue(server).blockMs(5_000).runOnce(job -> "sent");

        assertEquals(new QueueWorkerResult(1, 1, 0, 0), result);
    }

    @Test
    void aWaitEndsAfterTheTimeWithoutAskingTheServerAllTheTime() {
        Server server = new Server();
        long started = System.nanoTime();

        assertEquals(0, queue(server).blockMs(300).runOnce(job -> "sent").claimed());

        long took = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertTrue(took >= 250 && took < 5_000, "took " + took);
        assertTrue(server.count("FLOW.CLAIM_DUE") <= 10);
    }

    @Test
    void aWorkflowWorkerWaitsForAllItsStatesAtOnce() {
        Server server = new Server();
        server.arrivesWhileWaiting = flow("late", "packed");
        AtomicReference<String> handledIn = new AtomicReference<>();
        Workflow order =
                workflow(
                        server,
                        ctx -> {
                            handledIn.set(ctx.state());
                            return Outcomes.complete("done");
                        },
                        "paid",
                        "packed");

        assertEquals(1, order.worker("w", null).blockMs(5_000).runOnce());

        assertEquals("packed", handledIn.get());
        List<Object> waiting = server.calls("FLOW.CLAIM_DUE").get(2);
        assertTrue(waiting.contains("paid") && waiting.contains("packed"), waiting.toString());
    }

    @Test
    void aWorkflowWorkerWithNoStatesDoesNotClaimWhenBlocking() {
        Server server = new Server(flow("a", "paid"));
        FerricStoreClient client = FerricStoreClient.fromExecutor(server, new JsonCodec());
        Workflow empty = new Workflow(client, "order", "paid");

        assertEquals(0, empty.worker("w", null).blockMs(5_000).runOnce());
        assertEquals(0, server.count("FLOW.CLAIM_DUE"));

        Workflow registered = workflow(server, ctx -> Outcomes.complete("done"), "paid");
        assertEquals(0, registered.worker("w", List.of()).blockMs(5_000).runOnce());
        assertEquals(0, server.count("FLOW.CLAIM_DUE"));
    }

    @Test
    void aDrainDoesNotWaitForAWaitingClaim() throws Exception {
        Server server = new Server();
        server.sleepsWhileWaiting = true;
        QueueWorkerSession session = queue(server).blockMs(60_000).openSession(job -> "sent");
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        server.awaitCount("FLOW.CLAIM_DUE", 1);
        long started = System.nanoTime();

        session.drain(java.time.Duration.ofSeconds(10));

        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 3_000);
        assertEquals(0, poll.get(10, TimeUnit.SECONDS).claimed());
    }

    @Test
    void settingsAreChecked() {
        List<Function<QueueWorker, QueueWorker>> wrong =
                List.of(worker -> worker.leaseMs(0), worker -> worker.blockMs(-1));
        QueueWorker worker = queue(new Server());

        for (Function<QueueWorker, QueueWorker> setting : wrong) {
            assertThrows(IllegalArgumentException.class, () -> setting.apply(worker));
        }
    }

    private static void assertRenewalsHaveEnded(Server server) throws InterruptedException {
        Thread.sleep(50);
        int ended = server.count("FLOW.EXTEND_LEASE");
        Thread.sleep(150);
        assertEquals(ended, server.count("FLOW.EXTEND_LEASE"));
    }

    private int runOnce(WorkflowWorker worker, boolean async) throws Exception {
        return async ? worker.runOnceAsync(threads).get(10, TimeUnit.SECONDS) : worker.runOnce();
    }

    private static QueueWorker queue(Server server) {
        FerricStoreClient client = FerricStoreClient.fromExecutor(server, new JsonCodec());
        return new Queue(client, "email", "queued").worker("w");
    }

    private static Workflow workflow(Server server, WorkflowHandler handler, String... states) {
        FerricStoreClient client = FerricStoreClient.fromExecutor(server, new JsonCodec());
        Workflow workflow = new Workflow(client, "order", states[0]);
        for (String state : states) {
            workflow.state(state, handler);
        }
        return workflow;
    }

    private static Map<Object, Object> flow(String id, String state) {
        return new HashMap<>(
                Map.of(
                        "id",
                        id,
                        "state",
                        "running",
                        "run_state",
                        state,
                        "partition_key",
                        "p1",
                        "lease_token",
                        "lease-" + id,
                        "fencing_token",
                        1L));
    }

    /** Jackson cannot write it: it holds itself. */
    static final class Unstorable {
        public Unstorable getSelf() {
            return this;
        }
    }

    private static final class BytesOnly implements Codec {
        @Override
        public byte[] encode(Object value) {
            return (byte[]) value;
        }

        @Override
        public Object decode(byte[] value) {
            return value;
        }

        @Override
        public <T> T decode(byte[] value, Class<T> type) {
            return type.cast(value);
        }
    }

    private static final class Server implements CommandExecutor {
        private final List<Map<Object, Object>> due = new ArrayList<>();
        private final List<List<Object>> calls = new ArrayList<>();
        private final List<Map<Object, Object>> held = new ArrayList<>();
        private boolean releasedComeBack;
        private boolean sleepsWhileWaiting;
        private Map<Object, Object> arrivesWhileWaiting;
        private String rejectFlowOutcome;
        private Function<Integer, FerricStoreException> renewal = asked -> null;

        @SafeVarargs
        private Server(Map<Object, Object>... flows) {
            for (Map<Object, Object> flow : flows) {
                due.add(flow);
            }
        }

        @Override
        public Object execute(List<Object> args) {
            synchronized (calls) {
                calls.add(new ArrayList<>(args));
                calls.notifyAll();
            }
            switch (Resp.string(args.get(0))) {
                case "FLOW.CLAIM_DUE" -> {
                    return claim(args);
                }
                case "FLOW.EXTEND_LEASE" -> {
                    FerricStoreException refusal = renewal.apply(count("FLOW.EXTEND_LEASE"));
                    if (refusal != null) {
                        throw refusal;
                    }
                    return flow(Resp.string(args.get(1)), "paid");
                }
                case "FLOW.RELEASE", "FLOW.RELEASE_MANY" -> {
                    synchronized (calls) {
                        if (releasedComeBack && calls.size() < 100) {
                            due.addAll(held);
                            held.clear();
                        }
                    }
                    if ("FLOW.RELEASE_MANY".equals(args.get(0))) {
                        return List.of("OK");
                    }
                }
                case "FLOW.STEP_CONTINUE" -> {
                    String id = Resp.string(args.get(1));
                    return List.of(id, "p1", "renewed-" + id, 2L);
                }
                case "FLOW.COMPLETE", "FLOW.TRANSITION" -> {
                    if (rejectFlowOutcome != null
                            && rejectFlowOutcome.equals(Resp.string(args.get(1)))) {
                        throw NativeProtocolException.frameTooLarge(
                                "native request frame exceeds the server max_frame_bytes limit");
                    }
                    return "OK";
                }
                default -> {
                    return "OK";
                }
            }
            return "OK";
        }

        private Object claim(List<Object> args) {
            int block = args.indexOf("BLOCK");
            if (block >= 0 && sleepsWhileWaiting) {
                pause(((Number) args.get(block + 1)).longValue());
            }
            synchronized (calls) {
                if (block >= 0 && arrivesWhileWaiting != null) {
                    due.add(arrivesWhileWaiting);
                    arrivesWhileWaiting = null;
                }
                int limit = ((Number) args.get(args.indexOf("LIMIT") + 1)).intValue();
                List<Map<Object, Object>> taken =
                        new ArrayList<>(due.subList(0, Math.min(limit, due.size())));
                due.subList(0, taken.size()).clear();
                held.addAll(taken);
                return taken;
            }
        }

        private static void pause(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            }
        }

        private List<List<Object>> calls(String command) {
            synchronized (calls) {
                return calls.stream().filter(call -> command.equals(call.get(0))).toList();
            }
        }

        private int count(String command) {
            return calls(command).size();
        }

        private List<Object> call(String command) {
            return calls(command).get(0);
        }

        private Object option(String command, String name) {
            List<Object> call = call(command);
            assertTrue(call.contains(name), call.toString());
            return ((Number) call.get(call.indexOf(name) + 1)).longValue();
        }

        private String text(String command, String name) {
            List<Object> call = call(command);
            return Resp.string(call.get(call.indexOf(name) + 1));
        }

        private void awaitCount(String command, int wanted) throws InterruptedException {
            synchronized (calls) {
                while (count(command) < wanted) {
                    calls.wait(5_000);
                }
            }
        }

        private void awaitRenewalWith(String token) throws InterruptedException {
            synchronized (calls) {
                while (calls("FLOW.EXTEND_LEASE").stream()
                        .noneMatch(call -> token.equals(call.get(2)))) {
                    calls.wait(5_000);
                }
            }
        }
    }
}
