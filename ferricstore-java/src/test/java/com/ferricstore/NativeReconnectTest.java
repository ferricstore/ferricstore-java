package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** A client outlives its connection: the next command opens a new one. */
@Timeout(30)
final class NativeReconnectTest {
    @Test
    void theCommandAfterALostConnectionConnectsAgain() throws Exception {
        try (Server server = new Server();
                NativeExecutor executor = NativeExecutor.connect(server.uri())) {
            assertEquals("1 GET", answer(executor, "GET", "a"));

            NativeProtocolException lost =
                    assertThrows(
                            NativeProtocolException.class,
                            () -> executor.execute(List.of("DROP", "a")));
            assertEquals(RequestDelivery.UNKNOWN, lost.delivery());

            assertEquals("2 GET", answer(executor, "GET", "a"));
            assertEquals("2 GET", answer(executor, "GET", "b"));
        }
    }

    @Test
    void aPipelineAndASessionAlsoConnectAgain() throws Exception {
        try (Server server = new Server();
                NativeExecutor executor = NativeExecutor.connect(server.uri())) {
            lose(executor);
            assertEquals(
                    List.of("2 GET", "2 GET"),
                    executor
                            .pipelineAsync(List.of(List.of("GET", "a"), List.of("GET", "b")))
                            .get(5, TimeUnit.SECONDS)
                            .stream()
                            .map(Resp::string)
                            .toList());

            lose(executor);
            try (SessionCommandExecutor session = executor.openSession()) {
                assertEquals("3 GET", Resp.string(session.execute(List.of("GET", "a"))));
            }
        }
    }

    @Test
    void aRequestThatWasNotSentYetIsSentOnTheNewConnection() throws Exception {
        try (Server server = new Server();
                NativeExecutor executor = NativeExecutor.connect(server.uri())) {
            CompletableFuture<CompletableFuture<Object>> waiting = new CompletableFuture<>();
            executor.runWithWriteLockForTesting(
                    () -> {
                        CompletableFuture<Object> request =
                                executor.executeAsync(List.of("GET", "a"));
                        server.dropConnections();
                        request.orTimeout(5, TimeUnit.SECONDS).exceptionally(late -> late).join();
                        waiting.complete(request);
                    });

            assertEquals("2 GET", Resp.string(waiting.join().get()));
        }
    }

    @Test
    void aServerThatIsAwayIsTriedAgainByEachCommand() throws Exception {
        Server first = new Server();
        try (NativeExecutor executor = NativeExecutor.connect(first.uri())) {
            first.close();
            lose(executor);

            for (int attempt = 0; attempt < 3; attempt++) {
                NativeProtocolException away =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> executor.execute(List.of("GET", "a")));
                assertEquals(RequestDelivery.NOT_SENT, away.delivery());
                assertTrue(away.getMessage().contains("reconnect"), away.getMessage());
            }

            try (Server second = new Server(first.port())) {
                assertEquals("1 GET", answer(executor, "GET", "a"));
                assertEquals(1, second.connections.get());
            }
        }
    }

    @Test
    void manyLossesLeaveOneConnectionAndNoThreads() throws Exception {
        try (Server server = new Server()) {
            NativeExecutor executor = NativeExecutor.connect(server.uri());
            for (int round = 1; round <= 20; round++) {
                assertEquals(round + " GET", answer(executor, "GET", "a"));
                lose(executor);
            }
            assertEquals("21 GET", answer(executor, "GET", "a"));

            assertTrue(readers() <= 2, readers() + " reader threads");
            assertEquals(1, server.awaitOpen(1));
            executor.close();
            assertEquals(0, server.awaitOpen(0));
        }
    }

    @Test
    void commandsThatFindTheConnectionLostShareTheNewOne() throws Exception {
        try (Server server = new Server();
                NativeExecutor executor = NativeExecutor.connect(server.uri())) {
            lose(executor);

            List<CompletableFuture<Object>> commands =
                    java.util.stream.IntStream.range(0, 50)
                            .mapToObj(key -> executor.executeAsync(List.of("GET", "key" + key)))
                            .toList();
            for (CompletableFuture<Object> command : commands) {
                assertEquals("2 GET", Resp.string(command.get(5, TimeUnit.SECONDS)));
            }
            assertEquals(2, server.connections.get());
        }
    }

    @Test
    void reconnectAlwaysReRunsAuthAndDoesNotSpinOnWrongpass() throws Exception {
        try (Server server = new Server()) {
            server.authRequired.set(true);
            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://worker.1:secret@127.0.0.1:" + server.port())) {
                assertEquals(1, server.authCalls.get());
                assertEquals("1 GET", answer(executor, "GET", "a"));

                // Drop connection: reconnect MUST re-run AUTH with the same credentials.
                lose(executor);
                assertEquals("2 GET", answer(executor, "GET", "a"));
                assertEquals(2, server.authCalls.get());

                // Simulate login revocation/expiry: next reconnect AUTH returns WRONGPASS.
                server.rejectAuth.set(true);
                lose(executor);

                NativeProtocolException failure =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> executor.execute(List.of("GET", "a")));
                assertEquals(RequestDelivery.NOT_SENT, failure.delivery());
                NativeServerException authCause =
                        assertInstanceOf(NativeServerException.class, failure.getCause());
                assertEquals(NativeProtocol.STATUS_AUTH, authCause.status());
                assertTrue(authCause.getMessage().contains("WRONGPASS"), authCause.getMessage());
                // Exactly one AUTH attempt on reconnect (no infinite spin!).
                assertEquals(3, server.authCalls.get());
                assertEquals(3, server.connections.get());
            }
        }
    }

    @Test
    void aClosedClientDoesNotConnectAgain() throws Exception {
        try (Server server = new Server()) {
            NativeExecutor executor = NativeExecutor.connect(server.uri());
            lose(executor);
            assertEquals("2 GET", answer(executor, "GET", "a"));
            CompletableFuture<Object> unanswered = executor.executeAsync(List.of("HANG", "a"));
            server.hanging.await();

            executor.close();

            ExecutionException inFlight =
                    assertThrows(
                            ExecutionException.class, () -> unanswered.get(5, TimeUnit.SECONDS));
            assertEquals(
                    RequestDelivery.UNKNOWN,
                    assertInstanceOf(NativeProtocolException.class, inFlight.getCause())
                            .delivery());
            assertEquals(
                    RequestDelivery.NOT_SENT,
                    assertThrows(
                                    NativeProtocolException.class,
                                    () -> executor.execute(List.of("GET", "a")))
                            .delivery());
            assertEquals(2, server.connections.get());
        }
    }

    @Test
    void interruptingPushReconnectDoesNotCancelReplacementForOtherCallers() throws Exception {
        try (Server server = new Server()) {
            server.advertiseCompact = true;
            server.pauseSecondHello = new CountDownLatch(1);
            server.secondHelloReceived = new CountDownLatch(1);
            try (NativeExecutor executor = NativeExecutor.connect(server.uri())) {
                lose(executor);

                PushSubscriptionOptions options =
                        PushSubscriptionOptions.builder(
                                        ClaimDueOptions.builder("wf", "w1").state("queued").build())
                                .build();
                AtomicReference<RuntimeException> pushError = new AtomicReference<>();
                CountDownLatch pushStarted = new CountDownLatch(1);
                Thread pushCaller =
                        new Thread(
                                () -> {
                                    pushStarted.countDown();
                                    try {
                                        executor.openPushSubscription(options).close();
                                    } catch (RuntimeException failure) {
                                        pushError.set(failure);
                                    }
                                },
                                "push-reconnect-caller");
                pushCaller.start();
                assertTrue(pushStarted.await(5, TimeUnit.SECONDS));
                assertTrue(server.secondHelloReceived.await(5, TimeUnit.SECONDS));

                CompletableFuture<Object> otherCaller = executor.executeAsync(List.of("GET", "a"));
                pushCaller.interrupt();
                pushCaller.join(5_000);

                NativeProtocolException interrupted =
                        assertInstanceOf(NativeProtocolException.class, pushError.get());
                assertEquals(RequestDelivery.NOT_SENT, interrupted.delivery());
                assertInstanceOf(InterruptedException.class, interrupted.getCause());

                server.pauseSecondHello.countDown();
                assertEquals("2 GET", Resp.string(otherCaller.get(5, TimeUnit.SECONDS)));
                assertEquals(2, server.connections.get());
            }
        }
    }

    @Test
    void openPushSubscriptionWrapsReconnectFailureAsNotSentProtocolException() throws Exception {
        Server server = new Server();
        server.advertiseCompact = true;
        try (NativeExecutor executor = NativeExecutor.connect(server.uri())) {
            server.close();
            lose(executor);

            PushSubscriptionOptions options =
                    PushSubscriptionOptions.builder(
                                    ClaimDueOptions.builder("wf", "w1").state("queued").build())
                            .build();
            NativeProtocolException failure =
                    assertThrows(
                            NativeProtocolException.class,
                            () -> executor.openPushSubscription(options));
            assertEquals(RequestDelivery.NOT_SENT, failure.delivery());
        }
    }

    @Test
    void closingRootCancelsPendingPipelineRetryOnRetiredReplacement() throws Exception {
        try (Server server = new Server()) {
            server.busyThenDropConnection = 2;
            NativeExecutor executor = NativeExecutor.connect(server.uri());
            lose(executor);

            CompletableFuture<List<Object>> pipeline =
                    executor.pipelineAsync(List.of(List.of("GET", "a"), List.of("GET", "b")));
            assertTrue(server.busyDropCompleted.await(5, TimeUnit.SECONDS));
            assertEquals(0, server.awaitOpen(0));

            executor.close();

            ExecutionException error =
                    assertThrows(ExecutionException.class, () -> pipeline.get(2, TimeUnit.SECONDS));
            assertInstanceOf(NativeProtocolException.class, error.getCause());
        }
    }

    @Test
    void repeatedPreWriteGoAwayIsBoundedEvenWithoutDeadlineAndNeverLeaksSignal() throws Exception {
        try (Server server = new Server()) {
            server.advertiseCompact = true;
            server.alwaysGoAwayBeforeHello = true;
            try (NativeExecutor executor = NativeExecutor.connect(server.uri())) {
                NativeProtocolException failure =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> executor.execute(List.of("BLPOP", "queue", "0")));
                assertEquals(RequestDelivery.NOT_SENT, failure.delivery());
                assertNoInternalGoAwaySignal(failure);
                assertTrue(
                        server.connections.get() <= 6,
                        "expected bounded reconnects, saw " + server.connections.get());

                NativeProtocolException queryFailure =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> executor.flowQuery("FROM runs RETURN RECORD", Map.of()));
                assertEquals(RequestDelivery.NOT_SENT, queryFailure.delivery());
                assertNoInternalGoAwaySignal(queryFailure);

                ExecutionException ccError =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        executor.completeAndClaimAsync(
                                                        null,
                                                        1_000L,
                                                        ClaimDueOptions.builder("wf", "w1")
                                                                .state("queued")
                                                                .build(),
                                                        30_000L,
                                                        1)
                                                .get(5, TimeUnit.SECONDS));
                assertNoInternalGoAwaySignal(
                        assertInstanceOf(NativeProtocolException.class, ccError.getCause()));

                PushSubscriptionOptions pushOptions =
                        PushSubscriptionOptions.builder(
                                        ClaimDueOptions.builder("wf", "w1").state("queued").build())
                                .build();
                NativeProtocolException pushFailure =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> executor.openPushSubscription(pushOptions));
                assertEquals(RequestDelivery.NOT_SENT, pushFailure.delivery());
                assertNoInternalGoAwaySignal(pushFailure);
            }
        }
    }

    @Test
    void flowQueryCompleteAndClaimAndPushRetryPreWriteDisconnect() throws Exception {
        try (Server server = new Server()) {
            server.advertiseCompact = true;
            try (NativeExecutor executor = NativeExecutor.connect(server.uri())) {
                CompletableFuture<CompletableFuture<Object>> queryHolder =
                        new CompletableFuture<>();
                executor.runWithWriteLockForTesting(
                        () -> {
                            CompletableFuture<Object> query =
                                    executor.flowQueryAsync("FROM runs RETURN RECORD", Map.of());
                            server.dropConnections();
                            query.orTimeout(5, TimeUnit.SECONDS).exceptionally(late -> late).join();
                            queryHolder.complete(query);
                        });
                assertEquals("2 QUERY", Resp.string(queryHolder.join().get(5, TimeUnit.SECONDS)));
            }
        }

        try (Server server = new Server()) {
            server.advertiseCompact = true;
            try (NativeExecutor executor = NativeExecutor.connect(server.uri())) {
                CompletableFuture<CompletableFuture<NativeCompactFlowCodec.DecodedCompleteAndClaim>>
                        ccHolder = new CompletableFuture<>();
                executor.runWithWriteLockForTesting(
                        () -> {
                            CompletableFuture<NativeCompactFlowCodec.DecodedCompleteAndClaim> cc =
                                    executor.completeAndClaimAsync(
                                            null,
                                            1_000L,
                                            ClaimDueOptions.builder("wf", "w1")
                                                    .state("queued")
                                                    .build(),
                                            30_000L,
                                            1);
                            server.dropConnections();
                            cc.orTimeout(5, TimeUnit.SECONDS).exceptionally(late -> null).join();
                            ccHolder.complete(cc);
                        });
                assertEquals(0, ccHolder.join().get(5, TimeUnit.SECONDS).claimed().size());
            }
        }

        try (Server server = new Server()) {
            server.advertiseCompact = true;
            try (NativeExecutor executor = NativeExecutor.connect(server.uri())) {
                PushSubscriptionOptions pushOptions =
                        PushSubscriptionOptions.builder(
                                        ClaimDueOptions.builder("wf", "w1").state("queued").build())
                                .build();
                AtomicReference<FlowPushSubscription> subRef = new AtomicReference<>();
                AtomicReference<RuntimeException> subErr = new AtomicReference<>();
                executor.runWithWriteLockForTesting(
                        () -> {
                            Thread opener =
                                    new Thread(
                                            () -> {
                                                try {
                                                    subRef.set(
                                                            executor.openPushSubscription(
                                                                    pushOptions));
                                                } catch (RuntimeException failure) {
                                                    subErr.set(failure);
                                                }
                                            },
                                            "push-prewrite-drop");
                            opener.start();
                            try {
                                Thread.sleep(30);
                            } catch (InterruptedException ignored) {
                                Thread.currentThread().interrupt();
                            }
                            server.dropConnections();
                            try {
                                opener.join(5_000);
                            } catch (InterruptedException ignored) {
                                Thread.currentThread().interrupt();
                            }
                        });
                assertNull(subErr.get());
                try (FlowPushSubscription sub = subRef.get()) {
                    assertNotNull(sub);
                }
            }
        }
    }

    @Test
    void oversizedSingleRequestIsRefusedLocallyWithoutClosingConnection() throws Exception {
        try (Server server = new Server()) {
            server.maxFrameBytes = 64 * 1024;
            try (NativeExecutor executor = NativeExecutor.connect(server.uri())) {
                assertEquals("1 GET", answer(executor, "GET", "before"));

                NativeProtocolException oversized =
                        assertThrows(
                                NativeProtocolException.class,
                                () ->
                                        executor.execute(
                                                List.of("SET", "huge", new byte[128 * 1024])));
                assertEquals(RequestDelivery.NOT_SENT, oversized.delivery());
                assertTrue(oversized.isFrameTooLarge());
                assertEquals(1, server.connections.get());

                // Also verify a body that fits max_frame_bytes alone, but exceeds it with the
                // 24-byte header.
                NativeProtocolException headerOverflow =
                        assertThrows(
                                NativeProtocolException.class,
                                () ->
                                        executor.execute(
                                                List.of("SET", "edge", new byte[64 * 1024 - 16])));
                assertEquals(RequestDelivery.NOT_SENT, headerOverflow.delivery());
                assertTrue(headerOverflow.isFrameTooLarge());

                assertEquals("1 GET", answer(executor, "GET", "after"));
                assertEquals(1, server.connections.get());
            }
        }
    }

    @Test
    void oversizedHandlerResultFailsOnlyThatFlowOverRealNativeConnection() throws Exception {
        byte[] huge = new byte[128 * 1024];
        try (Server server = new Server()) {
            server.maxFrameBytes = 64 * 1024;
            server.queueFlows(List.of(flow("job-1", "queued"), flow("job-2", "queued")));
            try (NativeExecutor executor = NativeExecutor.connect(server.uri());
                    FerricStoreClient client =
                            FerricStoreClient.fromExecutor(executor, new RawCodec())) {
                QueueWorkerResult result =
                        new Queue(client, "email", "queued")
                                .worker("w")
                                .runOnce(job -> "job-1".equals(job.id()) ? huge : "sent");

                assertEquals(new QueueWorkerResult(2, 1, 0, 1), result);
                assertEquals(List.of("job-1"), server.failedFlows);
                assertEquals(List.of("job-2"), server.completedFlows);
                assertEquals(1, server.connections.get());
            }
        }

        verifyOversizedWorkflowResult(huge, false);
        verifyOversizedWorkflowResult(huge, true);
    }

    private static void verifyOversizedWorkflowResult(byte[] huge, boolean async) throws Exception {
        java.util.concurrent.ExecutorService pool =
                java.util.concurrent.Executors.newSingleThreadExecutor();
        try (Server server = new Server()) {
            server.maxFrameBytes = 64 * 1024;
            server.queueFlows(List.of(flow("wf-1", "paid"), flow("wf-2", "paid")));
            try (NativeExecutor executor = NativeExecutor.connect(server.uri());
                    FerricStoreClient client =
                            FerricStoreClient.fromExecutor(executor, new RawCodec())) {
                Workflow order = new Workflow(client, "order", "paid");
                order.state(
                        "paid",
                        ctx -> Outcomes.complete("wf-1".equals(ctx.id()) ? huge : "shipped"));

                int handled =
                        async
                                ? order.worker("w", null)
                                        .runOnceAsync(pool)
                                        .get(5, TimeUnit.SECONDS)
                                : order.worker("w", null).runOnce();

                assertEquals(2, handled);
                assertEquals(List.of("wf-1"), server.failedFlows);
                assertEquals(List.of("wf-2"), server.completedFlows);
                assertEquals(1, server.connections.get());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static Map<String, Object> flow(String id, String runState) {
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("id", id);
        record.put("state", "running");
        record.put("run_state", runState);
        record.put("partition_key", "p1");
        record.put("lease_token", "lease-" + id);
        record.put("fencing_token", 1L);
        return record;
    }

    private static void assertNoInternalGoAwaySignal(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            assertTrue(
                    !current.getClass().getName().contains("GoAwaySignal"),
                    "leaked internal GoAwaySignal: " + current.getClass().getName());
            current = current.getCause();
        }
    }

    private static void lose(NativeExecutor executor) {
        assertThrows(NativeProtocolException.class, () -> executor.execute(List.of("DROP", "a")));
    }

    private static String answer(NativeExecutor executor, String... command) {
        return Resp.string(executor.execute(List.<Object>of((Object[]) command)));
    }

    private static long readers() throws InterruptedException {
        for (int wait = 0; wait < 50 && countReaders() > 2; wait++) {
            Thread.sleep(20);
        }
        return countReaders();
    }

    private static long countReaders() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> "ferricstore-native-reader".equals(thread.getName()))
                .count();
    }

    /** Answers with the number of the connection and the name of the command. */
    private static final class Server implements AutoCloseable {
        private final ServerSocket listener;
        private final AtomicInteger connections = new AtomicInteger();
        private final AtomicInteger authCalls = new AtomicInteger();
        private final AtomicBoolean authRequired = new AtomicBoolean();
        private final AtomicBoolean rejectAuth = new AtomicBoolean();
        private final CountDownLatch hanging = new CountDownLatch(1);
        private final List<Socket> open = new java.util.concurrent.CopyOnWriteArrayList<>();
        private boolean advertiseCompact;
        private CountDownLatch pauseSecondHello;
        private CountDownLatch secondHelloReceived;
        private int busyThenDropConnection;
        private final CountDownLatch busyDropCompleted = new CountDownLatch(1);
        private boolean alwaysGoAwayBeforeHello;
        private int maxFrameBytes;
        private final List<Map<String, Object>> dueFlows =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        private final List<String> failedFlows = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final List<String> completedFlows =
                new java.util.concurrent.CopyOnWriteArrayList<>();

        private Server() throws IOException {
            this(0);
        }

        private Server(int port) throws IOException {
            listener = new ServerSocket(port, 50, InetAddress.getLoopbackAddress());
            start(this::accept);
        }

        private void queueFlows(List<Map<String, Object>> flows) {
            dueFlows.addAll(flows);
        }

        private int port() {
            return listener.getLocalPort();
        }

        private String uri() {
            return "ferric://127.0.0.1:" + port();
        }

        private void accept() throws IOException {
            while (true) {
                Socket socket = listener.accept();
                int number = connections.incrementAndGet();
                open.add(socket);
                start(
                        () -> {
                            try (socket) {
                                serve(socket, number);
                            } finally {
                                open.remove(socket);
                            }
                        });
            }
        }

        private void serve(Socket socket, int number) throws IOException {
            while (true) {
                NativeFrame request;
                try {
                    request = NativeExecutorTest.readRequest(socket);
                } catch (AssertionError ended) {
                    return;
                }
                Object answer;
                if (request.identity().opcode() == NativeProtocol.OP_HELLO) {
                    if (!serveHello(socket, request, number)) {
                        return;
                    }
                    continue;
                } else if (request.identity().opcode() == NativeProtocol.OP_AUTH) {
                    if (!serveAuth(socket, request)) {
                        return;
                    }
                    continue;
                } else if (maxFrameBytes > 0
                        && (long) NativeProtocol.HEADER_BYTES + request.body().length
                                > maxFrameBytes) {
                    // Simulate a real server killing the connection on an oversized frame.
                    return;
                } else if (request.identity().opcode() == NativeProtocol.OP_PIPELINE) {
                    if (number == busyThenDropConnection) {
                        NativeExecutorTest.writeResponse(
                                socket,
                                request.identity(),
                                0,
                                NativeProtocol.STATUS_BUSY,
                                Map.of(
                                        "code",
                                        "busy",
                                        "retryable",
                                        true,
                                        "safe_to_retry",
                                        true,
                                        "retry_after_ms",
                                        10_000L));
                        busyDropCompleted.countDown();
                        return;
                    }
                    answer =
                            List.of(List.of("ok", number + " GET"), List.of("ok", number + " GET"));
                } else if (request.identity().opcode() == NativeProtocol.OP_FLOW_CLAIM_DUE) {
                    Map<?, ?> body = (Map<?, ?>) NativeValueCodec.decode(request.body());
                    answer = takeDueFlows(((Number) body.get("limit")).intValue());
                } else if (request.identity().opcode()
                        == FlowCommand.COMPLETE.nativeOpcode().orElseThrow()) {
                    Map<?, ?> body = (Map<?, ?>) NativeValueCodec.decode(request.body());
                    completedFlows.add(Resp.string(body.get("id")));
                    answer = "OK";
                } else if (request.identity().opcode()
                        == FlowCommand.FAIL.nativeOpcode().orElseThrow()) {
                    Map<?, ?> body = (Map<?, ?>) NativeValueCodec.decode(request.body());
                    failedFlows.add(Resp.string(body.get("id")));
                    answer = "OK";
                } else if (request.identity().opcode() == NativeProtocol.OP_FLOW_QUERY) {
                    answer = number + " QUERY";
                } else if (request.identity().opcode()
                        == NativeProtocol.OP_FLOW_COMPLETE_AND_CLAIM) {
                    writeEmptyCompleteAndClaim(socket, request.identity());
                    continue;
                } else if (request.identity().opcode() == NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE
                        || request.identity().opcode() == NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE) {
                    answer = "OK";
                } else {
                    if (!serveCommandExec(socket, request, number)) {
                        return;
                    }
                    continue;
                }
                NativeExecutorTest.writeResponse(
                        socket, request.identity(), 0, NativeProtocol.STATUS_OK, answer);
            }
        }

        private boolean serveHello(Socket socket, NativeFrame request, int number)
                throws IOException {
            if (number == 2 && secondHelloReceived != null) {
                secondHelloReceived.countDown();
                try {
                    if (!pauseSecondHello.await(10, TimeUnit.SECONDS)) {
                        return false;
                    }
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            if (alwaysGoAwayBeforeHello) {
                writeGoAway(socket);
            }
            Object answer =
                    advertiseCompact
                            ? compactHello(maxFrameBytes)
                            : helloAnswer(maxFrameBytes, authRequired.get());
            NativeExecutorTest.writeResponse(
                    socket, request.identity(), 0, NativeProtocol.STATUS_OK, answer);
            return true;
        }

        private boolean serveAuth(Socket socket, NativeFrame request) throws IOException {
            authCalls.incrementAndGet();
            if (rejectAuth.get()) {
                NativeExecutorTest.writeResponse(
                        socket,
                        request.identity(),
                        0,
                        NativeProtocol.STATUS_AUTH,
                        Map.of(
                                "code",
                                "auth",
                                "message",
                                "WRONGPASS invalid username-password pair"));
                return false;
            }
            NativeExecutorTest.writeResponse(
                    socket, request.identity(), 0, NativeProtocol.STATUS_OK, "OK");
            return true;
        }

        private boolean serveCommandExec(Socket socket, NativeFrame request, int number)
                throws IOException {
            Map<?, ?> body = (Map<?, ?>) NativeValueCodec.decode(request.body());
            String command = Resp.string(body.get("command"));
            if ("DROP".equals(command)) {
                return false;
            }
            if ("HANG".equals(command)) {
                hanging.countDown();
                return true;
            }
            if ("FLOW.CLAIM_DUE".equals(command)) {
                List<?> args = (List<?>) body.get("args");
                int limit = intOption(args, "LIMIT");
                NativeExecutorTest.writeResponse(
                        socket,
                        request.identity(),
                        0,
                        NativeProtocol.STATUS_OK,
                        takeDueFlows(limit));
                return true;
            }
            if ("FLOW.EXTEND_LEASE".equals(command)) {
                NativeExecutorTest.writeResponse(
                        socket, request.identity(), 0, NativeProtocol.STATUS_OK, "OK");
                return true;
            }
            if (number == busyThenDropConnection) {
                NativeExecutorTest.writeResponse(
                        socket,
                        request.identity(),
                        0,
                        NativeProtocol.STATUS_BUSY,
                        Map.of(
                                "code",
                                "busy",
                                "retryable",
                                true,
                                "safe_to_retry",
                                true,
                                "retry_after_ms",
                                10_000L));
                busyDropCompleted.countDown();
                return false;
            }
            NativeExecutorTest.writeResponse(
                    socket,
                    request.identity(),
                    0,
                    NativeProtocol.STATUS_OK,
                    number + " " + command);
            return true;
        }

        private static int intOption(List<?> args, String name) {
            for (int i = 0; i + 1 < args.size(); i++) {
                if (name.equals(Resp.string(args.get(i)))) {
                    return ((Number) args.get(i + 1)).intValue();
                }
            }
            return 1;
        }

        private List<Map<String, Object>> takeDueFlows(int limit) {
            List<Map<String, Object>> batch = new java.util.ArrayList<>();
            while (batch.size() < limit && !dueFlows.isEmpty()) {
                batch.add(dueFlows.remove(0));
            }
            return batch;
        }

        private static void writeGoAway(Socket socket) throws IOException {
            NativeExecutorTest.writeResponse(
                    socket,
                    new NativeFrame.Identity(0, NativeProtocol.OP_GOAWAY, 0),
                    0,
                    NativeProtocol.STATUS_OK,
                    Map.of("reason", "maintenance", "grace_ms", 100L, "reconnect", true));
        }

        private static void writeEmptyCompleteAndClaim(Socket socket, NativeFrame.Identity identity)
                throws IOException {
            ByteArrayOutputStream reply = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(reply)) {
                out.writeShort(NativeProtocol.STATUS_OK);
                out.writeByte(NativeCompactFlowCodec.COMPACT_COMPLETE_AND_CLAIM);
                out.writeByte(0x00); // COMPLETE_ALL_OK
                out.writeInt(0);
                out.writeByte(0x00); // CLAIM_OK
                out.writeInt(0);
            }
            writeRawResponse(
                    socket, identity, NativeProtocol.FLAG_CUSTOM_PAYLOAD, reply.toByteArray());
        }

        private static Map<String, Object> helloAnswer(int maxFrameBytes, boolean authRequired) {
            if (maxFrameBytes <= 0) {
                return NativeExecutorTest.hello(authRequired, 4096);
            }
            Map<String, Object> limits = new LinkedHashMap<>();
            limits.put("max_response_bytes", 1_048_576L);
            limits.put("max_frame_bytes", (long) maxFrameBytes);
            Map<String, Object> caps = new LinkedHashMap<>();
            caps.put("limits", limits);
            caps.put("response_codecs", Map.of("compact_response_opcodes", Map.of()));
            Map<String, Object> hello = new LinkedHashMap<>();
            hello.put("protocol", "ferricstore-native");
            hello.put("version", 1L);
            hello.put("auth_required", authRequired);
            hello.put("capabilities", caps);
            return hello;
        }

        private static Map<String, Object> compactHello(int maxFrameBytes) {
            Map<String, Object> codecs = new LinkedHashMap<>();
            codecs.put(
                    "flow_complete_and_claim_v1",
                    List.of((long) NativeProtocol.OP_FLOW_COMPLETE_AND_CLAIM));
            codecs.put("flow_push_batch_v1", List.of((long) NativeProtocol.OP_FLOW_PUSH_BATCH));
            Map<String, Object> limits = new LinkedHashMap<>();
            limits.put("max_response_bytes", 1_048_576L);
            if (maxFrameBytes > 0) {
                limits.put("max_frame_bytes", (long) maxFrameBytes);
            }
            Map<String, Object> caps = new LinkedHashMap<>();
            caps.put("limits", limits);
            caps.put("response_codecs", Map.of("compact_response_opcodes", codecs));
            Map<String, Object> hello = new LinkedHashMap<>();
            hello.put("protocol", "ferricstore-native");
            hello.put("version", 1L);
            hello.put("auth_required", false);
            hello.put("capabilities", caps);
            return hello;
        }

        private static void writeRawResponse(
                Socket socket, NativeFrame.Identity identity, int flags, byte[] body)
                throws IOException {
            ByteArrayOutputStream frame = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(frame)) {
                out.write(NativeProtocol.MAGIC);
                out.writeByte(NativeProtocol.RESPONSE_VERSION);
                out.writeByte(flags);
                out.writeInt((int) identity.laneId());
                out.writeShort(identity.opcode());
                out.writeLong(identity.requestId());
                out.writeInt(body.length);
                out.write(body);
            }
            OutputStream raw = socket.getOutputStream();
            raw.write(frame.toByteArray());
            raw.flush();
        }

        private void dropConnections() {
            open.forEach(
                    socket -> {
                        try {
                            socket.close();
                        } catch (IOException ignored) {
                            // It is gone already.
                        }
                    });
        }

        private int awaitOpen(int wanted) throws InterruptedException {
            for (int wait = 0; wait < 100 && open.size() != wanted; wait++) {
                Thread.sleep(20);
            }
            return open.size();
        }

        /** Takes no new connections; those that are open stay. */
        @Override
        public void close() throws IOException {
            listener.close();
        }

        private static void start(Task task) {
            Thread thread =
                    new Thread(
                            () -> {
                                try {
                                    task.run();
                                } catch (SocketException expected) {
                                    // The test closed it.
                                } catch (IOException failure) {
                                    throw new java.io.UncheckedIOException(failure);
                                }
                            },
                            "reconnect-test-server");
            thread.setDaemon(true);
            thread.start();
        }

        @FunctionalInterface
        private interface Task {
            void run() throws IOException;
        }
    }
}
