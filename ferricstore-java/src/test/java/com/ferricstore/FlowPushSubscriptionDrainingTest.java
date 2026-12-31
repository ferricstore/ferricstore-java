package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.EOFException;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Deterministic unit tests for every {@link FlowPushSubscription} per-subscription credit tracking,
 * draining, early server close, in-flight grant conservation, and draining-cap state transition.
 */
@Timeout(30)
final class FlowPushSubscriptionDrainingTest {

    @Test
    void switchWithZeroRemainingCreditsUnsubscribesOldImmediatelyWithoutDraining()
            throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        ExecutorService serverPool = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    serverPool.submit(
                            () ->
                                    serve(
                                            server,
                                            (socket, req) ->
                                                    handleImmediateDrainRequest(
                                                            socket, req, events)));

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                try (FlowPushSubscription sub = openSub(client, 1, 1, "p-0")) {
                    List<ClaimedItem> first = sub.nextBatch(Duration.ofSeconds(3));
                    assertNotNull(first);
                    assertEquals(0L, sub.creditsForTesting(1L));

                    sub.updatePreferences(List.of("p-1"), null);
                    assertEquals(2L, sub.id());
                    assertEquals(0, sub.drainingCountForTesting());
                    assertTrue(
                            events.contains("UNSUB:1"),
                            "old sub with 0 credits must unsubscribe immediately: " + events);
                }
            }
            served.get(5, TimeUnit.SECONDS);
            assertEquals(List.of("SUB:1:1", "SUB:2:0", "UNSUB:1", "UNSUB:2"), events);
        } finally {
            serverPool.shutdownNow();
        }
    }

    @Test
    void earlyServerCloseOfDrainingSubscriptionTransfersUnusedCreditsToActive() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch creditTransferred = new CountDownLatch(1);
        AtomicReference<Socket> serverSocketRef = new AtomicReference<>();
        CountDownLatch sub2Ready = new CountDownLatch(1);
        ExecutorService serverPool = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    serverPool.submit(
                            () ->
                                    serve(
                                            server,
                                            (socket, req) ->
                                                    handleEarlyCloseRequest(
                                                            socket,
                                                            req,
                                                            events,
                                                            serverSocketRef,
                                                            sub2Ready,
                                                            creditTransferred)));

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                try (FlowPushSubscription sub = openSub(client, 3, 3, "p-0")) {
                    assertEquals(1, sub.nextBatch(Duration.ofSeconds(3)).size());
                    sub.updatePreferences(List.of("p-1"), null);
                    assertTrue(sub2Ready.await(3, TimeUnit.SECONDS));
                    assertEquals(1, sub.drainingCountForTesting());
                    assertEquals(2L, sub.creditsForTesting(1L));

                    writeTerminatedLocked(serverSocketRef.get(), 1L, "draining sub closed early");

                    assertTrue(
                            creditTransferred.await(5, TimeUnit.SECONDS),
                            "expected unused 2 credits to transfer to sub 2: " + events);
                    assertEquals(0, sub.drainingCountForTesting());
                    List<ClaimedItem> transferred = sub.nextBatch(Duration.ofSeconds(3));
                    assertNotNull(transferred);
                    assertEquals(2, transferred.size());
                    assertEquals("j2", transferred.get(0).id());
                    assertEquals("j3", transferred.get(1).id());
                }
            }
            served.get(5, TimeUnit.SECONDS);
            assertEquals(List.of("SUB:1:3", "SUB:2:0", "CREDIT:2:2", "UNSUB:2"), events);
        } finally {
            serverPool.shutdownNow();
        }
    }

    @Test
    void deliveryBeforeGrantOkConservesCreditsAndDelaysUnsubscribeUntilGrantCompletes()
            throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch creditReceived = new CountDownLatch(1);
        CountDownLatch releaseCreditOk = new CountDownLatch(1);
        CountDownLatch unsub1Sent = new CountDownLatch(1);
        ExecutorService serverPool = Executors.newSingleThreadExecutor();
        ExecutorService callerPool = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    serverPool.submit(
                            () ->
                                    serve(
                                            server,
                                            (socket, req) ->
                                                    handleDeferredGrantDeliveryRequest(
                                                            socket,
                                                            req,
                                                            events,
                                                            creditReceived,
                                                            releaseCreditOk,
                                                            unsub1Sent)));

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                try (FlowPushSubscription sub = openSub(client, 0, 2, "p-0")) {
                    Future<?> grantFuture = callerPool.submit(() -> sub.grantCredits(2));
                    assertTrue(creditReceived.await(5, TimeUnit.SECONDS));

                    List<ClaimedItem> batch = sub.nextBatch(Duration.ofSeconds(3));
                    assertNotNull(batch);
                    assertEquals(2, batch.size());
                    assertEquals(-2L, sub.creditsForTesting(1L));

                    sub.updatePreferences(List.of("p-1"), null);
                    assertEquals(2L, sub.id());
                    assertEquals(1, sub.drainingCountForTesting());
                    assertFalse(
                            events.contains("UNSUB:1"),
                            "must not unsubscribe while inFlightGrants > 0: " + events);

                    releaseCreditOk.countDown();
                    grantFuture.get(5, TimeUnit.SECONDS);
                    assertTrue(
                            unsub1Sent.await(5, TimeUnit.SECONDS),
                            "expected async UNSUB:1 once in-flight grant confirmed: " + events);
                }
            }
            served.get(5, TimeUnit.SECONDS);
            assertEquals(List.of("SUB:1:0", "CREDIT:1:2", "SUB:2:0", "UNSUB:1", "UNSUB:2"), events);
        } finally {
            callerPool.shutdownNow();
            serverPool.shutdownNow();
        }
    }

    @Test
    void inFlightGrantFinishingOkAfterCloseTransfersOnlyUnconsumedCredits() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch credit1Received = new CountDownLatch(1);
        CountDownLatch releaseCredit1Ok = new CountDownLatch(1);
        CountDownLatch transferredCredit2 = new CountDownLatch(1);
        AtomicReference<Socket> serverSocketRef = new AtomicReference<>();
        ExecutorService serverPool = Executors.newSingleThreadExecutor();
        ExecutorService callerPool = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    serverPool.submit(
                            () ->
                                    serve(
                                            server,
                                            (socket, req) ->
                                                    handleDeferredGrantAfterCloseRequest(
                                                            socket,
                                                            req,
                                                            events,
                                                            serverSocketRef,
                                                            credit1Received,
                                                            releaseCredit1Ok,
                                                            transferredCredit2)));

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                try (FlowPushSubscription sub = openSub(client, 0, 3, "p-0")) {
                    Future<?> grantFuture = callerPool.submit(() -> sub.grantCredits(3));
                    assertTrue(credit1Received.await(5, TimeUnit.SECONDS));
                    assertEquals(1, sub.nextBatch(Duration.ofSeconds(3)).size());
                    assertEquals(-1L, sub.creditsForTesting(1L));

                    sub.updatePreferences(List.of("p-1"), null);
                    writeTerminatedLocked(serverSocketRef.get(), 1L, "closed early");
                    awaitDrainingCount(sub, 0);

                    // GRANT(1, 3) finishes OK: -1 + 3 = 2 unconsumed credits transfer to sub 2.
                    releaseCredit1Ok.countDown();
                    grantFuture.get(5, TimeUnit.SECONDS);
                    assertTrue(transferredCredit2.await(5, TimeUnit.SECONDS));
                    assertEquals(2L, sub.creditsForTesting(2L));
                }
            }
            served.get(5, TimeUnit.SECONDS);
            assertEquals(
                    List.of("SUB:1:0", "CREDIT:1:3", "SUB:2:0", "CREDIT:2:2", "UNSUB:2"), events);
        } finally {
            callerPool.shutdownNow();
            serverPool.shutdownNow();
        }
    }

    @Test
    void inFlightGrantRefusedAsUnknownAfterSwitchRetriesOnCurrentActive() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch credit1Received = new CountDownLatch(1);
        CountDownLatch releaseCredit1Error = new CountDownLatch(1);
        CountDownLatch credit2Succeeded = new CountDownLatch(1);
        ExecutorService serverPool = Executors.newSingleThreadExecutor();
        ExecutorService callerPool = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    serverPool.submit(
                            () ->
                                    serve(
                                            server,
                                            (socket, req) ->
                                                    handleRefusedUnknownCreditRequest(
                                                            socket,
                                                            req,
                                                            events,
                                                            credit1Received,
                                                            releaseCredit1Error,
                                                            credit2Succeeded)));

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                try (FlowPushSubscription sub = openSub(client, 0, 2, "p-0")) {
                    Future<?> grantFuture = callerPool.submit(() -> sub.grantCredits(2));
                    assertTrue(credit1Received.await(5, TimeUnit.SECONDS));

                    sub.updatePreferences(List.of("p-1"), null);
                    assertEquals(2L, sub.id());

                    releaseCredit1Error.countDown();
                    grantFuture.get(5, TimeUnit.SECONDS);
                    assertTrue(credit2Succeeded.await(5, TimeUnit.SECONDS));
                    assertEquals(2L, sub.creditsForTesting(2L));
                }
            }
            served.get(5, TimeUnit.SECONDS);
            assertTrue(events.contains("CREDIT:1:2"), events.toString());
            assertTrue(events.contains("CREDIT:2:2"), events.toString());
        } finally {
            callerPool.shutdownNow();
            serverPool.shutdownNow();
        }
    }

    @Test
    void drainingCapDelaysSwitchUntilSlotFreesAndNeverStallsHeartbeats() throws Exception {
        AtomicInteger heartbeats = new AtomicInteger();
        CountDownLatch heartbeatsWhileBlocked = new CountDownLatch(4);
        AtomicReference<Socket> serverSocketRef = new AtomicReference<>();
        ExecutorService serverPool = Executors.newSingleThreadExecutor();
        ExecutorService switchPool = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    serverPool.submit(
                            () ->
                                    serve(
                                            server,
                                            (socket, req) ->
                                                    handleDrainingCapRequest(
                                                            socket,
                                                            req,
                                                            serverSocketRef,
                                                            heartbeats,
                                                            heartbeatsWhileBlocked)));

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                try (FlowPushSubscription sub = openSub(client, 1, 1, "p-0")) {
                    sub.setMaxDrainingForTesting(1);
                    sub.updatePreferences(List.of("p-1"), null);
                    assertEquals(2L, sub.id());
                    assertEquals(1, sub.drainingCountForTesting());
                    sub.grantCredits(1);

                    Future<?> blockedSwitch =
                            switchPool.submit(() -> sub.updatePreferences(List.of("p-2"), null));
                    Thread.sleep(100L);
                    assertFalse(
                            blockedSwitch.isDone(),
                            "switch must wait while draining.size() == maxDraining");

                    writeJobsLocked(
                            serverSocketRef.get(),
                            1L,
                            List.of(new ClaimedItem("j-drain", "t-d", 1L, "p-0")));
                    blockedSwitch.get(5, TimeUnit.SECONDS);
                    assertEquals(3L, sub.id());
                }

                ClaimDueOptions poolClaim =
                        ClaimDueOptions.builder("wf", "w2").partitionKey("ANY").build();
                WorkerPoolOptions poolOpts =
                        WorkerPoolOptions.builder("cap-pool", List.of("p-0", "p-1", "p-2", "p-3"))
                                .ttlMs(1_000L)
                                .worker("w2")
                                .build();
                try (FlowPushSubscription poolSub =
                        client.openPushSubscription(
                                PushSubscriptionOptions.builder(poolClaim)
                                        .initialCredits(1)
                                        .maxBatch(1)
                                        .workerPool(poolOpts)
                                        .build())) {
                    poolSub.setMaxDrainingForTesting(0);
                    poolSub.setDrainingWaitTimeoutForTesting(Duration.ofSeconds(10));
                    assertTrue(
                            heartbeatsWhileBlocked.await(4, TimeUnit.SECONDS),
                            "WorkerPoolHeartbeat must keep firing while pool rotation waits on"
                                    + " draining cap (observed beats="
                                    + heartbeats.get()
                                    + ")");
                }
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            switchPool.shutdownNow();
            serverPool.shutdownNow();
        }
    }

    @Test
    void closeUnsubscribesActiveAndAllRemainingDrainingSubscriptions() throws Exception {
        List<Long> unsubscribed = new CopyOnWriteArrayList<>();
        ExecutorService serverPool = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    serverPool.submit(
                            () ->
                                    serve(
                                            server,
                                            (socket, req) -> {
                                                if (req.identity().opcode()
                                                        == NativeProtocol
                                                                .OP_FLOW_PUSH_UNSUBSCRIBE) {
                                                    unsubscribed.add(
                                                            MockNativeServerSupport.readLong(
                                                                    req.body(), 1));
                                                }
                                                writeOkLocked(socket, req.identity());
                                            }));

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                try (FlowPushSubscription sub = openSub(client, 1, 1, "p-0")) {
                    sub.updatePreferences(List.of("p-1"), null);
                    sub.grantCredits(1);
                    sub.updatePreferences(List.of("p-2"), null);
                    assertEquals(2, sub.drainingCountForTesting());
                    assertEquals(3L, sub.id());
                }
            }
            served.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(1L, 2L, 3L), unsubscribed);
        } finally {
            serverPool.shutdownNow();
        }
    }

    private static FlowPushSubscription openSub(
            FerricStoreClient client, int initialCredits, int maxBatch, String partition) {
        ClaimDueOptions claim =
                ClaimDueOptions.builder("wf", "w1")
                        .partitionKey("ANY")
                        .preferPartitions(List.of(partition))
                        .build();
        return client.openPushSubscription(
                PushSubscriptionOptions.builder(claim)
                        .initialCredits(initialCredits)
                        .maxBatch(maxBatch)
                        .build());
    }

    private static void handleImmediateDrainRequest(
            Socket socket, NativeFrame req, List<String> events) throws IOException {
        int op = req.identity().opcode();
        if (op == NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE) {
            long subId = MockNativeServerSupport.readLong(req.body(), 1);
            int init = MockNativeServerSupport.readInt(req.body(), 9);
            events.add("SUB:" + subId + ":" + init);
            writeOkLocked(socket, req.identity());
            if (subId == 1L) {
                writeJobsLocked(socket, 1L, List.of(new ClaimedItem("j1", "t1", 1L, "p-0")));
            }
        } else if (op == NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE) {
            events.add("UNSUB:" + MockNativeServerSupport.readLong(req.body(), 1));
            writeOkLocked(socket, req.identity());
        } else {
            writeOkLocked(socket, req.identity());
        }
    }

    private static void handleEarlyCloseRequest(
            Socket socket,
            NativeFrame req,
            List<String> events,
            AtomicReference<Socket> serverSocketRef,
            CountDownLatch sub2Ready,
            CountDownLatch creditTransferred)
            throws IOException {
        serverSocketRef.set(socket);
        int op = req.identity().opcode();
        if (op == NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE) {
            long subId = MockNativeServerSupport.readLong(req.body(), 1);
            int init = MockNativeServerSupport.readInt(req.body(), 9);
            events.add("SUB:" + subId + ":" + init);
            writeOkLocked(socket, req.identity());
            if (subId == 1L) {
                writeJobsLocked(socket, 1L, List.of(new ClaimedItem("j1", "t1", 1L, "p-0")));
            } else if (subId == 2L) {
                sub2Ready.countDown();
            }
        } else if (op == NativeProtocol.OP_FLOW_PUSH_CREDIT) {
            long subId = MockNativeServerSupport.readLong(req.body(), 1);
            int grant = MockNativeServerSupport.readInt(req.body(), 9);
            events.add("CREDIT:" + subId + ":" + grant);
            writeOkLocked(socket, req.identity());
            writeJobsLocked(
                    socket,
                    subId,
                    List.of(
                            new ClaimedItem("j2", "t2", 2L, "p-1"),
                            new ClaimedItem("j3", "t3", 3L, "p-1")));
            creditTransferred.countDown();
        } else if (op == NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE) {
            events.add("UNSUB:" + MockNativeServerSupport.readLong(req.body(), 1));
            writeOkLocked(socket, req.identity());
        } else {
            writeOkLocked(socket, req.identity());
        }
    }

    private static void handleDeferredGrantDeliveryRequest(
            Socket socket,
            NativeFrame req,
            List<String> events,
            CountDownLatch creditReceived,
            CountDownLatch releaseCreditOk,
            CountDownLatch unsub1Sent)
            throws IOException {
        int op = req.identity().opcode();
        if (op == NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE) {
            long subId = MockNativeServerSupport.readLong(req.body(), 1);
            int init = MockNativeServerSupport.readInt(req.body(), 9);
            events.add("SUB:" + subId + ":" + init);
            writeOkLocked(socket, req.identity());
        } else if (op == NativeProtocol.OP_FLOW_PUSH_CREDIT) {
            long subId = MockNativeServerSupport.readLong(req.body(), 1);
            int grant = MockNativeServerSupport.readInt(req.body(), 9);
            events.add("CREDIT:" + subId + ":" + grant);
            writeJobsLocked(
                    socket,
                    subId,
                    List.of(
                            new ClaimedItem("j1", "t1", 1L, "p-0"),
                            new ClaimedItem("j2", "t2", 2L, "p-0")));
            creditReceived.countDown();
            sendDeferredResponse(
                    socket, req.identity(), releaseCreditOk, NativeProtocol.STATUS_OK, "OK");
        } else if (op == NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE) {
            long subId = MockNativeServerSupport.readLong(req.body(), 1);
            events.add("UNSUB:" + subId);
            writeOkLocked(socket, req.identity());
            if (subId == 1L) {
                unsub1Sent.countDown();
            }
        } else {
            writeOkLocked(socket, req.identity());
        }
    }

    private static void handleDeferredGrantAfterCloseRequest(
            Socket socket,
            NativeFrame req,
            List<String> events,
            AtomicReference<Socket> serverSocketRef,
            CountDownLatch credit1Received,
            CountDownLatch releaseCredit1Ok,
            CountDownLatch transferredCredit2)
            throws IOException {
        serverSocketRef.set(socket);
        int op = req.identity().opcode();
        if (op == NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE) {
            long subId = MockNativeServerSupport.readLong(req.body(), 1);
            int init = MockNativeServerSupport.readInt(req.body(), 9);
            events.add("SUB:" + subId + ":" + init);
            writeOkLocked(socket, req.identity());
        } else if (op == NativeProtocol.OP_FLOW_PUSH_CREDIT) {
            long subId = MockNativeServerSupport.readLong(req.body(), 1);
            int grant = MockNativeServerSupport.readInt(req.body(), 9);
            events.add("CREDIT:" + subId + ":" + grant);
            if (subId == 1L) {
                writeJobsLocked(socket, 1L, List.of(new ClaimedItem("j1", "t1", 1L, "p-0")));
                credit1Received.countDown();
                sendDeferredResponse(
                        socket, req.identity(), releaseCredit1Ok, NativeProtocol.STATUS_OK, "OK");
            } else {
                writeOkLocked(socket, req.identity());
                transferredCredit2.countDown();
            }
        } else if (op == NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE) {
            events.add("UNSUB:" + MockNativeServerSupport.readLong(req.body(), 1));
            writeOkLocked(socket, req.identity());
        } else {
            writeOkLocked(socket, req.identity());
        }
    }

    private static void handleRefusedUnknownCreditRequest(
            Socket socket,
            NativeFrame req,
            List<String> events,
            CountDownLatch credit1Received,
            CountDownLatch releaseCredit1Error,
            CountDownLatch credit2Succeeded)
            throws IOException {
        int op = req.identity().opcode();
        if (op == NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE) {
            events.add("SUB:" + MockNativeServerSupport.readLong(req.body(), 1));
            writeOkLocked(socket, req.identity());
        } else if (op == NativeProtocol.OP_FLOW_PUSH_CREDIT) {
            long subId = MockNativeServerSupport.readLong(req.body(), 1);
            int grant = MockNativeServerSupport.readInt(req.body(), 9);
            events.add("CREDIT:" + subId + ":" + grant);
            if (subId == 1L) {
                credit1Received.countDown();
                sendDeferredResponse(
                        socket,
                        req.identity(),
                        releaseCredit1Error,
                        NativeProtocol.STATUS_ERROR,
                        Map.of(
                                "code",
                                "error",
                                "message",
                                "ERR unknown flow push subscription_id"));
            } else {
                writeOkLocked(socket, req.identity());
                credit2Succeeded.countDown();
            }
        } else if (op == NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE) {
            events.add("UNSUB:" + MockNativeServerSupport.readLong(req.body(), 1));
            writeOkLocked(socket, req.identity());
        } else {
            writeOkLocked(socket, req.identity());
        }
    }

    private static void handleDrainingCapRequest(
            Socket socket,
            NativeFrame req,
            AtomicReference<Socket> serverSocketRef,
            AtomicInteger heartbeats,
            CountDownLatch heartbeatsWhileBlocked)
            throws IOException {
        serverSocketRef.set(socket);
        if (req.identity().opcode() == NativeProtocol.OP_FLOW_WORKER_HEARTBEAT) {
            int beat = heartbeats.incrementAndGet();
            if (beat >= 2) {
                heartbeatsWhileBlocked.countDown();
            }
            writeResponseLocked(
                    socket,
                    req.identity(),
                    NativeProtocol.STATUS_OK,
                    Map.of(
                            "assigned_partitions",
                            List.of("p-" + (beat % 4)),
                            "epoch",
                            (long) beat,
                            "settling",
                            false,
                            "workers",
                            2L));
        } else {
            writeOkLocked(socket, req.identity());
        }
    }

    private static void awaitDrainingCount(FlowPushSubscription sub, int expected)
            throws InterruptedException {
        long waitEnd = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (sub.drainingCountForTesting() != expected && System.nanoTime() < waitEnd) {
            Thread.sleep(10L);
        }
        assertEquals(expected, sub.drainingCountForTesting());
    }

    private static void sendDeferredResponse(
            Socket socket,
            NativeFrame.Identity identity,
            CountDownLatch gate,
            int status,
            Object value) {
        Thread replier =
                new Thread(
                        () -> {
                            try {
                                if (gate.await(5, TimeUnit.SECONDS)) {
                                    writeResponseLocked(socket, identity, status, value);
                                }
                            } catch (InterruptedException | IOException ignored) {
                                // Server closing.
                            }
                        });
        replier.setDaemon(true);
        replier.start();
    }

    private static void writeOkLocked(Socket socket, NativeFrame.Identity identity)
            throws IOException {
        writeResponseLocked(socket, identity, NativeProtocol.STATUS_OK, "OK");
    }

    private static void writeResponseLocked(
            Socket socket, NativeFrame.Identity identity, int status, Object value)
            throws IOException {
        synchronized (socket) {
            MockNativeServerSupport.writeResponse(socket, identity, 0, status, value);
        }
    }

    private static void writeJobsLocked(Socket socket, long subId, List<ClaimedItem> jobs)
            throws IOException {
        synchronized (socket) {
            MockNativeServerSupport.writePushJobsBatch(socket, subId, jobs);
        }
    }

    private static void writeTerminatedLocked(Socket socket, long subId, String message)
            throws IOException {
        synchronized (socket) {
            MockNativeServerSupport.writePushTerminated(
                    socket, subId, NativeProtocol.STATUS_ERROR, message);
        }
    }

    @FunctionalInterface
    private interface FrameHandler {
        void handle(Socket socket, NativeFrame request) throws IOException;
    }

    private static Void serve(ServerSocket server, FrameHandler handler) throws IOException {
        try (Socket socket = server.accept()) {
            MockNativeServerSupport.writeResponse(
                    socket,
                    MockNativeServerSupport.readRequest(socket).identity(),
                    0,
                    NativeProtocol.STATUS_OK,
                    MockNativeServerSupport.helloMap(true, true, true, false));
            try {
                while (true) {
                    NativeFrame req = MockNativeServerSupport.readRequest(socket);
                    handler.handle(socket, req);
                }
            } catch (EOFException ignored) {
                // Client closed cleanly.
            }
        }
        return null;
    }
}
