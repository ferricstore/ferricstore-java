package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.HandshakeCompletedListener;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

final class NativeExecutorTest {
    @Test
    void batchesPayloadlessFlowCreatesWithoutInventingAnEmptyPayload() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    assertEquals(
                                            List.of(
                                                    "kv_mget_v1",
                                                    "ok_list_v1",
                                                    "pipeline_v1",
                                                    "flow_claim_jobs_v1",
                                                    "flow_query_result_v1",
                                                    "flow_record_v1"),
                                            list(map(hello.body()).get("compact_response_codecs"))
                                                    .stream()
                                                    .map(NativeExecutorTest::text)
                                                    .toList());
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame createMany = readRequest(socket);
                                    assertEquals(0x020F, createMany.identity().opcode());
                                    assertEquals(0, createMany.flags());
                                    Map<String, Object> payload = map(createMany.body());
                                    List<Object> items = list(payload.get("items"));
                                    assertEquals(2, items.size());
                                    assertFalse(objectMap(items.get(0)).containsKey("payload"));
                                    assertFalse(objectMap(items.get(1)).containsKey("payload"));
                                    writeResponse(
                                            socket,
                                            createMany.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "OK");
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                List<Object> results =
                        executor.pipelineAsync(List.of(flowCreate("id-a"), flowCreate("id-b")))
                                .get(5, TimeUnit.SECONDS);
                assertEquals(
                        List.of("OK", "OK"),
                        results.stream().map(NativeExecutorTest::text).toList());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void batchesFlowCreatesWithPayloadAsOneCompactNativeRequest() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame createMany = readRequest(socket);
                                    assertEquals(0x020F, createMany.identity().opcode());
                                    assertEquals(
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD, createMany.flags());
                                    assertEquals(0x90, Byte.toUnsignedInt(createMany.body()[0]));
                                    writeResponse(
                                            socket,
                                            createMany.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "OK");
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                List<Object> results =
                        executor.pipelineAsync(
                                        List.of(
                                                flowCreate("id-a", new byte[] {0, 1}),
                                                flowCreate("id-b", new byte[] {(byte) 0xff})))
                                .get(5, TimeUnit.SECONDS);
                assertEquals(
                        List.of("OK", "OK"),
                        results.stream().map(NativeExecutorTest::text).toList());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void compactGetPipelinePreservesMissingValuesWithoutPerItemFrames() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame pipeline = readRequest(socket);
                                    assertEquals(
                                            NativeProtocol.OP_PIPELINE,
                                            pipeline.identity().opcode());
                                    assertEquals(
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD, pipeline.flags());
                                    assertEquals(0x94, Byte.toUnsignedInt(pipeline.body()[0]));
                                    assertEquals(2, Byte.toUnsignedInt(pipeline.body()[1]));
                                    writeRawResponse(
                                            socket,
                                            pipeline.identity(),
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                            compactPipelineBody(new byte[] {1, 2}, null));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                List<Object> results =
                        executor.pipelineAsync(
                                        List.of(List.of("GET", "key-a"), List.of("GET", "missing")))
                                .get(5, TimeUnit.SECONDS);
                assertArrayEquals(new byte[] {1, 2}, (byte[]) results.get(0));
                assertEquals(null, results.get(1));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void sendsAnAsyncPipelineAsOneNativePipelineRequestAndPreservesOrder() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame pipeline = readRequest(socket);
                                    assertEquals(
                                            NativeProtocol.OP_PIPELINE,
                                            pipeline.identity().opcode());
                                    Map<String, Object> payload = map(pipeline.body());
                                    assertEquals("none", text(payload.get("atomicity")));
                                    assertEquals("pairs", text(payload.get("return")));
                                    List<Object> commands = list(payload.get("commands"));
                                    assertEquals(2, commands.size());
                                    Map<String, Object> first = objectMap(commands.get(0));
                                    Map<String, Object> second = objectMap(commands.get(1));
                                    assertEquals(
                                            (long) NativeProtocol.OP_COMMAND_EXEC,
                                            first.get("opcode"));
                                    assertEquals(1L, first.get("request_id"));
                                    assertEquals(
                                            "GET",
                                            text(objectMap(first.get("body")).get("command")));
                                    assertEquals(2L, second.get("request_id"));
                                    assertEquals(
                                            "SET",
                                            text(objectMap(second.get("body")).get("command")));

                                    writeResponse(
                                            socket,
                                            pipeline.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            List.of(
                                                    List.of("ok", "first"),
                                                    List.of("ok", "second")));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertEquals(
                        List.of("first", "second"),
                        executor
                                .pipelineAsync(
                                        List.of(
                                                List.of("GET", "key-a"),
                                                List.of("SET", "key-b", "value")))
                                .get(5, TimeUnit.SECONDS)
                                .stream()
                                .map(NativeExecutorTest::text)
                                .toList());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void validatesEveryPipelineChunkBeforeSendingTheFirstChunk() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    socket.setSoTimeout(500);
                                    assertThrows(
                                            SocketTimeoutException.class,
                                            () -> readRequest(socket));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                List<List<Object>> commands = new ArrayList<>(1_025);
                for (int index = 0; index < 1_024; index++) {
                    commands.add(List.of("PING"));
                }
                commands.add(List.of());

                CompletableFuture<List<Object>> response = executor.pipelineAsync(commands);
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> response.get(1, TimeUnit.SECONDS));
                NativeProtocolException protocol =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertEquals(RequestDelivery.NOT_SENT, protocol.delivery());
                served.get(5, TimeUnit.SECONDS);
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void flowQueryEncodingFailureIsAsynchronousNotSentAndWritesNoFrame() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    socket.setSoTimeout(500);
                                    assertThrows(
                                            SocketTimeoutException.class,
                                            () -> readRequest(socket));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                CompletableFuture<Object> response =
                        executor.flowQueryAsync(
                                "FROM jobs WHERE partition = :partition",
                                Map.of("partition", new Object()));
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> response.get(1, TimeUnit.SECONDS));
                NativeProtocolException protocol =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertEquals(RequestDelivery.NOT_SENT, protocol.delivery());
                served.get(5, TimeUnit.SECONDS);
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void localInvalidCommandPreservesItsPublicTypeAndWritesNoFrame() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    socket.setSoTimeout(500);
                                    assertThrows(
                                            SocketTimeoutException.class,
                                            () -> readRequest(socket));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                CompletableFuture<Object> response =
                        executor.executeAsync(List.of("FLOW.VALUE.MGET"));
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> response.get(1, TimeUnit.SECONDS));
                InvalidCommandException invalid =
                        assertInstanceOf(InvalidCommandException.class, failure.getCause());
                assertEquals(RequestDelivery.NOT_SENT, invalid.delivery());
                served.get(5, TimeUnit.SECONDS);
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void schedulesPipelineChunksWithinTheConfiguredPendingLimit() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 256 * 1024));

                                    NativeFrame first = readRequest(socket);
                                    assertEquals(
                                            1_024, list(map(first.body()).get("commands")).size());
                                    writeResponse(
                                            socket,
                                            first.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            pipelineResults(0, 1_024));

                                    NativeFrame second = readRequest(socket);
                                    assertEquals(
                                            1, list(map(second.body()).get("commands")).size());
                                    writeResponse(
                                            socket,
                                            second.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            pipelineResults(1_024, 1));
                                }
                                return null;
                            });

            NativeTransportOptions options =
                    NativeTransportOptions.builder().maxPendingRequests(1).build();
            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(), options)) {
                List<List<Object>> commands = new ArrayList<>(1_025);
                for (int index = 0; index < 1_025; index++) {
                    commands.add(List.of("PING"));
                }

                List<Object> results = executor.pipelineAsync(commands).get(5, TimeUnit.SECONDS);
                assertEquals(1_025, results.size());
                assertEquals("result-0", text(results.get(0)));
                assertEquals("result-1024", text(results.get(1_024)));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void multiplexesConcurrentRequestsAndCorrelatesOutOfOrderResponses() throws Exception {
        CountDownLatch requestsArrived = new CountDownLatch(1);
        CountDownLatch releaseResponses = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame first = readRequest(socket);
                                    NativeFrame second = readRequest(socket);
                                    String firstValue = commandArgument(first);
                                    String secondValue = commandArgument(second);
                                    requestsArrived.countDown();
                                    assertTrue(releaseResponses.await(5, TimeUnit.SECONDS));
                                    writeResponse(
                                            socket,
                                            second.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            secondValue);
                                    writeResponse(
                                            socket,
                                            first.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            firstValue);
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                CompletableFuture<Object> alpha = executor.executeAsync(List.of("ECHO", "alpha"));
                CompletableFuture<Object> beta = executor.executeAsync(List.of("ECHO", "beta"));

                assertTrue(requestsArrived.await(5, TimeUnit.SECONDS));
                assertFalse(alpha.isDone());
                assertFalse(beta.isDone());
                releaseResponses.countDown();
                assertEquals("alpha", text(alpha.get()));
                assertEquals("beta", text(beta.get()));
            }
            served.get();
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void rejectsRequestsBeyondTheBoundedNativePendingSet() throws Exception {
        CountDownLatch firstArrived = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame first = readRequest(socket);
                                    firstArrived.countDown();
                                    if (!release.await(5, TimeUnit.SECONDS)) {
                                        throw new IOException(
                                                "held native request was not released");
                                    }
                                    writeResponse(
                                            socket,
                                            first.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "first");
                                }
                                return null;
                            });

            NativeTransportOptions options =
                    NativeTransportOptions.builder().maxPendingRequests(1).build();
            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(), options)) {
                CompletableFuture<Object> held = executor.executeAsync(List.of("PING"));
                assertTrue(firstArrived.await(5, TimeUnit.SECONDS));
                CompletableFuture<Object> overflow = executor.executeAsync(List.of("PING"));

                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> overflow.get(1, TimeUnit.SECONDS));
                NativeProtocolException overloaded =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertTrue(overloaded.getMessage().contains("pending request limit"));

                release.countDown();
                assertEquals("first", text(held.get(5, TimeUnit.SECONDS)));
            } finally {
                release.countDown();
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void closeFailsAnAsyncRequestThatIsAlreadyInFlight() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    readRequest(socket);
                                    received.countDown();
                                    socket.getInputStream().read();
                                }
                                return null;
                            });

            NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort());
            CompletableFuture<Object> pending =
                    executor.executeAsync(List.of("SET", "key", "value"));
            assertTrue(received.await(5, TimeUnit.SECONDS));
            executor.close();

            ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> pending.get(1, TimeUnit.SECONDS));
            assertInstanceOf(NativeProtocolException.class, failure.getCause());
            assertTrue(failure.getCause().getMessage().contains("requests in flight"));
            served.get(1, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void scheduledBusyRetryTimesOutBeforeItsRetryIsSentAsNotSent() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame request = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            request.identity(),
                                            0,
                                            NativeProtocol.STATUS_BUSY,
                                            Map.of(
                                                    "message",
                                                    "busy",
                                                    "retryable",
                                                    true,
                                                    "safe_to_retry",
                                                    true,
                                                    "retry_after_ms",
                                                    1_000L));
                                    socket.setSoTimeout(500);
                                    assertThrows(
                                            SocketTimeoutException.class,
                                            () -> readRequest(socket));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.defaults(),
                            System::nanoTime,
                            Duration.ofMillis(100))) {
                CompletableFuture<Object> response = executor.executeAsync(List.of("PING"));
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> response.get(2, TimeUnit.SECONDS));
                NativeProtocolException timeout =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertEquals(RequestDelivery.NOT_SENT, timeout.delivery());
                served.get(2, TimeUnit.SECONDS);
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void closeCompletesAQueuedNativeRetryWithoutWaitingForItsDelay() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        CountDownLatch keepOpen = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame request = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            request.identity(),
                                            0,
                                            NativeProtocol.STATUS_BUSY,
                                            Map.of(
                                                    "message",
                                                    "busy",
                                                    "retryable",
                                                    true,
                                                    "safe_to_retry",
                                                    true,
                                                    "retry_after_ms",
                                                    10_000L));
                                    assertTrue(keepOpen.await(5, TimeUnit.SECONDS));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                CompletableFuture<Object> response = executor.executeAsync(List.of("PING"));
                assertThrows(TimeoutException.class, () -> response.get(1, TimeUnit.SECONDS));

                closeExecutor(executor);

                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> response.get(1, TimeUnit.SECONDS));
                NativeProtocolException closed =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertEquals(RequestDelivery.UNKNOWN, closed.delivery());
            } finally {
                keepOpen.countDown();
            }
            served.get(2, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void cancellingAQueuedRetryRemovesItsScheduledFutureAndNeverResubmits() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        CountDownLatch releaseServer = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame request = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            request.identity(),
                                            0,
                                            NativeProtocol.STATUS_BUSY,
                                            Map.of(
                                                    "message",
                                                    "busy",
                                                    "retryable",
                                                    true,
                                                    "safe_to_retry",
                                                    true,
                                                    "retry_after_ms",
                                                    60_000L));
                                    assertTrue(releaseServer.await(5, TimeUnit.SECONDS));
                                    socket.setSoTimeout(500);
                                    assertThrows(
                                            SocketTimeoutException.class,
                                            () -> readRequest(socket));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                RecordingScheduledExecutor retries = new RecordingScheduledExecutor();
                replaceRetryExecutor(executor, retries);

                CompletableFuture<Object> response = executor.executeAsync(List.of("PING"));
                assertTrue(retries.scheduled.await(5, TimeUnit.SECONDS));
                assertEquals(1, retries.getQueue().size());
                assertTrue(response.cancel(false));
                assertTrue(awaitCondition(() -> retries.getQueue().isEmpty()));

                Runnable scheduled = (Runnable) retries.lastScheduled.get();
                scheduled.run();
                releaseServer.countDown();
                served.get(2, TimeUnit.SECONDS);
            } finally {
                releaseServer.countDown();
            }
        } finally {
            releaseServer.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
    void closeAndCancellationBeforeRetryRegistrationDoNotLeakTheRetryOperation() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    socket.getInputStream().read();
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                RecordingScheduledExecutor retries = new RecordingScheduledExecutor();
                replaceRetryExecutor(executor, retries);
                CompletableFuture<Object> response = new CompletableFuture<>();
                Class<?> operationType =
                        Class.forName("com.ferricstore.NativeExecutor$RetryOperation");
                Constructor<?> operationConstructor =
                        operationType.getDeclaredConstructor(CompletableFuture.class);
                operationConstructor.setAccessible(true);
                Object operation = operationConstructor.newInstance(response);
                Set<?> operations = retryOperations(executor);
                response.whenComplete((ignored, failure) -> operations.remove(operation));
                response.cancel(false);
                closeExecutor(executor);

                Method completeAttempt =
                        NativeExecutor.class.getDeclaredMethod(
                                "completeAttempt",
                                int.class,
                                long.class,
                                byte[].class,
                                int.class,
                                int.class,
                                Long.class,
                                operationType,
                                NativeResponseCodec.Response.class);
                completeAttempt.setAccessible(true);
                completeAttempt.invoke(
                        executor,
                        0x0100,
                        1L,
                        new byte[0],
                        0,
                        0,
                        System.nanoTime() + TimeUnit.SECONDS.toNanos(30),
                        operation,
                        new NativeResponseCodec.Response(
                                NativeProtocol.STATUS_BUSY,
                                Map.of(
                                        "message",
                                        "busy",
                                        "retryable",
                                        true,
                                        "safe_to_retry",
                                        true,
                                        "retry_after_ms",
                                        60_000L)));

                assertEquals(0, operations.size());
                assertEquals(0, retries.getQueue().size());
                served.get(2, TimeUnit.SECONDS);
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void closesRawSocketWhenNativeConnectFailsBeforeOwnershipTransfer() {
        TrackingSocket raw =
                new TrackingSocket("raw", new ArrayList<>(), new IOException("connect"));

        IOException failure =
                assertThrows(
                        IOException.class,
                        () ->
                                NativeExecutor.connectSocketForTesting(
                                        endpoint(false),
                                        null,
                                        new StubSocketFactory(raw, null, null)));

        assertEquals("connect", failure.getMessage());
        assertEquals(1, raw.closeCalls());
    }

    @Test
    void closesRawSocketWhenTlsSocketCreationFailsBeforeOwnershipTransfer() throws Exception {
        TrackingSocket raw = new TrackingSocket("raw", new ArrayList<>(), null);
        IOException tlsFailure = new IOException("tls creation");

        IOException failure =
                assertThrows(
                        IOException.class,
                        () ->
                                NativeExecutor.connectSocketForTesting(
                                        endpoint(true),
                                        SSLContext.getDefault(),
                                        new StubSocketFactory(raw, null, tlsFailure)));

        assertSame(tlsFailure, failure);
        assertEquals(1, raw.closeCalls());
    }

    @Test
    void closesLayeredAndRawSocketsWhenTlsHandshakeFailsBeforeOwnershipTransfer() throws Exception {
        List<String> closeOrder = new ArrayList<>();
        TrackingSocket raw = new TrackingSocket("raw", closeOrder, null);
        TrackingSslSocket layered =
                new TrackingSslSocket(
                        "layered", closeOrder, new SSLHandshakeException("handshake"));

        SSLHandshakeException failure =
                assertThrows(
                        SSLHandshakeException.class,
                        () ->
                                NativeExecutor.connectSocketForTesting(
                                        endpoint(true),
                                        SSLContext.getDefault(),
                                        new StubSocketFactory(raw, layered, null)));

        assertEquals("handshake", failure.getMessage());
        assertEquals(1, layered.closeCalls());
        assertEquals(1, raw.closeCalls());
        assertEquals(List.of("layered", "raw"), closeOrder);
    }

    @Test
    void closesRawSocketWhenLayeredSocketComparesEqualWithoutBeingTheSameObject() throws Exception {
        TrackingSocket raw = new TrackingSocket("raw", new ArrayList<>(), null, true);
        TrackingSslSocket layered =
                new TrackingSslSocket(
                        "layered", new ArrayList<>(), new SSLHandshakeException("handshake"));

        SSLHandshakeException failure =
                assertThrows(
                        SSLHandshakeException.class,
                        () ->
                                NativeExecutor.connectSocketForTesting(
                                        endpoint(true),
                                        SSLContext.getDefault(),
                                        new StubSocketFactory(raw, layered, null)));

        assertEquals("handshake", failure.getMessage());
        assertEquals(1, raw.closeCalls());
    }

    @Test
    void preservesPrimaryTlsFailureWhenSocketCloseRethrowsThatSameFailure() throws Exception {
        SSLHandshakeException handshakeFailure = new SSLHandshakeException("handshake");
        IOException rawCloseFailure = new IOException("raw close");
        TrackingSocket raw =
                new TrackingSocket("raw", new ArrayList<>(), null, false, rawCloseFailure);
        TrackingSslSocket layered =
                new TrackingSslSocket(
                        "layered", new ArrayList<>(), handshakeFailure, handshakeFailure);

        SSLHandshakeException failure =
                assertThrows(
                        SSLHandshakeException.class,
                        () ->
                                NativeExecutor.connectSocketForTesting(
                                        endpoint(true),
                                        SSLContext.getDefault(),
                                        new StubSocketFactory(raw, layered, null)));

        assertSame(handshakeFailure, failure);
        assertEquals(List.of(rawCloseFailure), List.of(failure.getSuppressed()));
    }

    @Test
    void transfersOwnershipWithoutClosingAConnectedPlainSocket() throws Exception {
        TrackingSocket raw = new TrackingSocket("raw", new ArrayList<>(), null);

        Socket connected =
                NativeExecutor.connectSocketForTesting(
                        endpoint(false), null, new StubSocketFactory(raw, null, null));

        assertSame(raw, connected);
        assertEquals(0, raw.closeCalls());
        connected.close();
        assertEquals(1, raw.closeCalls());
    }

    @Test
    void transfersOwnershipWithoutClosingAConnectedTlsSocket() throws Exception {
        TrackingSocket raw = new TrackingSocket("raw", new ArrayList<>(), null);
        TrackingSslSocket layered = new TrackingSslSocket("layered", new ArrayList<>(), null);

        Socket connected =
                NativeExecutor.connectSocketForTesting(
                        endpoint(true),
                        SSLContext.getDefault(),
                        new StubSocketFactory(raw, layered, null));

        assertSame(layered, connected);
        assertEquals(0, layered.closeCalls());
        assertEquals(0, raw.closeCalls());
        connected.close();
        assertEquals(1, layered.closeCalls());
        assertEquals(0, raw.closeCalls());
    }

    @Test
    void closedNativeExecutorCannotOpenADedicatedSession() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket base = server.accept()) {
                                    NativeFrame hello = readRequest(base);
                                    writeResponse(
                                            base,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    server.setSoTimeout(750);
                                    try (Socket session = server.accept()) {
                                        NativeFrame sessionHello = readRequest(session);
                                        writeResponse(
                                                session,
                                                sessionHello.identity(),
                                                0,
                                                NativeProtocol.STATUS_OK,
                                                hello(false, 4096));
                                    } catch (SocketTimeoutException expected) {
                                        // A closed executor must not establish a session.
                                    }
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertDoesNotThrow(executor::close);

                NativeProtocolException error =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> {
                                    SessionCommandExecutor session = executor.openSession();
                                    session.close();
                                });
                assertEquals(RequestDelivery.NOT_SENT, error.delivery());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void closingNativeExecutorCancelsAnUnpublishedSessionOpening() throws Exception {
        CountDownLatch sessionHelloReceived = new CountDownLatch(1);
        CountDownLatch releaseServer = new CountDownLatch(1);
        ExecutorService tasks = Executors.newFixedThreadPool(2);
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket base = server.accept()) {
                                    NativeFrame hello = readRequest(base);
                                    writeResponse(
                                            base,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    try (Socket session = server.accept()) {
                                        readRequest(session);
                                        sessionHelloReceived.countDown();
                                        assertTrue(releaseServer.await(5, TimeUnit.SECONDS));
                                    }
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                Future<SessionCommandExecutor> opening = tasks.submit(executor::openSession);
                assertTrue(sessionHelloReceived.await(5, TimeUnit.SECONDS));

                assertDoesNotThrow(executor::close);
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> opening.get(1, TimeUnit.SECONDS));
                NativeProtocolException closed =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertEquals("native connection is closed", closed.getMessage());
                assertEquals(RequestDelivery.NOT_SENT, closed.delivery());
            } finally {
                releaseServer.countDown();
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            releaseServer.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    void closingNativeExecutorPublishesOnlyOneTerminalEvent() throws Exception {
        CountDownLatch releaseServer = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    assertTrue(releaseServer.await(5, TimeUnit.SECONDS));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertDoesNotThrow(executor::close);
                assertDoesNotThrow(executor::close);

                assertThrows(
                        NativeProtocolException.class, () -> executor.pollEvent(Duration.ZERO));
                assertNull(executor.pollEvent(Duration.ZERO));
            } finally {
                releaseServer.countDown();
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            releaseServer.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    void alreadyReturnedDedicatedSessionRemainsIndependentAfterParentClose() throws Exception {
        CountDownLatch parentClosed = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket base = server.accept()) {
                                    NativeFrame hello = readRequest(base);
                                    writeResponse(
                                            base,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    try (Socket session = server.accept()) {
                                        NativeFrame sessionHello = readRequest(session);
                                        writeResponse(
                                                session,
                                                sessionHello.identity(),
                                                0,
                                                NativeProtocol.STATUS_OK,
                                                hello(false, 4096));
                                        assertTrue(parentClosed.await(5, TimeUnit.SECONDS));
                                        NativeFrame ping = readRequest(session);
                                        writeResponse(
                                                session,
                                                ping.identity(),
                                                0,
                                                NativeProtocol.STATUS_OK,
                                                "PONG");
                                    }
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                            NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort());
                    SessionCommandExecutor session = executor.openSession()) {
                assertDoesNotThrow(executor::close);
                parentClosed.countDown();
                assertEquals("PONG", text(session.execute(List.of("PING"))));
            } finally {
                parentClosed.countDown();
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            parentClosed.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    void cancelledRequestDoesNotPoisonTheMultiplexedConnection() throws Exception {
        CountDownLatch firstReceived = new CountDownLatch(1);
        CountDownLatch respond = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame cancelled = readRequest(socket);
                                    firstReceived.countDown();
                                    assertTrue(respond.await(5, TimeUnit.SECONDS));
                                    writeResponse(
                                            socket,
                                            cancelled.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "ignored");

                                    NativeFrame next = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            next.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            commandArgument(next));
                                }
                                return null;
                            });

            NativeTransportOptions options =
                    NativeTransportOptions.builder().maxPendingRequests(1).build();
            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(), options)) {
                CompletableFuture<Object> cancelled =
                        executor.executeAsync(List.of("ECHO", "cancelled"));
                assertTrue(firstReceived.await(5, TimeUnit.SECONDS));
                assertTrue(cancelled.cancel(false));
                respond.countDown();

                assertEquals(
                        "still-usable",
                        text(
                                executor.executeAsync(List.of("ECHO", "still-usable"))
                                        .get(5, TimeUnit.SECONDS)));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            respond.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    void cancellationWhileWaitingForNativeWriteLockDoesNotSendAFrame() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    socket.setSoTimeout(2_000);
                                    assertThrows(
                                            SocketTimeoutException.class,
                                            () -> readRequest(socket));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                executor.runWithWriteLockForTesting(
                        () -> {
                            try {
                                CompletableFuture<Object> request =
                                        caller.submit(() -> executor.executeAsync(List.of("PING")))
                                                .get(1, TimeUnit.SECONDS);
                                assertTrue(request.cancel(false));
                            } catch (InterruptedException error) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(error);
                            } catch (ExecutionException | TimeoutException error) {
                                throw new AssertionError(error);
                            }
                        });
                served.get(5, TimeUnit.SECONDS);
            }
        } finally {
            caller.shutdownNow();
            tasks.shutdownNow();
        }
    }

    @Test
    void deadlineWhileWaitingForNativeWriteLockIsNotSent() throws Exception {
        AtomicBoolean expired = new AtomicBoolean();
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    socket.setSoTimeout(2_000);
                                    assertThrows(
                                            SocketTimeoutException.class,
                                            () -> readRequest(socket));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.defaults(),
                            () -> expired.get() ? 31_000_000_000L : 0L)) {
                AtomicReference<CompletableFuture<Object>> request = new AtomicReference<>();
                executor.runWithWriteLockForTesting(
                        () -> {
                            try {
                                request.set(
                                        caller.submit(() -> executor.executeAsync(List.of("PING")))
                                                .get(1, TimeUnit.SECONDS));
                                expired.set(true);
                                assertFalse(request.get().isDone());
                            } catch (InterruptedException error) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(error);
                            } catch (ExecutionException | TimeoutException error) {
                                throw new AssertionError(error);
                            }
                        });

                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> request.get().get(1, TimeUnit.SECONDS));
                NativeProtocolException timeout =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertEquals(RequestDelivery.NOT_SENT, timeout.delivery());
                served.get(5, TimeUnit.SECONDS);
            }
        } finally {
            caller.shutdownNow();
            tasks.shutdownNow();
        }
    }

    @Test
    void rejectsNativeResponsesAcceptedAfterTheAbsoluteDeadline() throws Exception {
        AtomicBoolean expired = new AtomicBoolean();
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame late = readRequest(socket);
                                    expired.set(true);
                                    writeResponse(
                                            socket,
                                            late.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "late");

                                    NativeFrame next = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            next.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "still-usable");
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.builder().maxPendingRequests(1).build(),
                            () -> expired.get() ? 31_000_000_000L : 0L)) {
                CompletableFuture<Object> late = executor.executeAsync(List.of("PING"));
                ExecutionException failure =
                        assertThrows(ExecutionException.class, () -> late.get(1, TimeUnit.SECONDS));
                NativeProtocolException timeout =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertTrue(timeout.getMessage().contains("timed out"));

                assertEquals(
                        "still-usable",
                        text(executor.executeAsync(List.of("PING")).get(1, TimeUnit.SECONDS)));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void rejectsLateNativeDecodeFailuresWithTimeoutPrecedence() throws Exception {
        AtomicBoolean expired = new AtomicBoolean();
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    NativeFrame command = readRequest(socket);
                                    expired.set(true);
                                    writeRawResponse(
                                            socket,
                                            command.identity(),
                                            0,
                                            new byte[] {0, 0, (byte) 0xff});
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.defaults(),
                            () -> expired.get() ? 31_000_000_000L : 0L)) {
                NativeProtocolException timeout =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> executor.execute(List.of("PING")));
                assertTrue(timeout.getMessage().contains("timed out"));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void rejectsLateNativeServerErrorsWithTimeoutPrecedence() throws Exception {
        AtomicInteger clockReads = new AtomicInteger();
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    NativeFrame command = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            command.identity(),
                                            0,
                                            NativeProtocol.STATUS_ERROR,
                                            Map.of("message", "late server error"));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.defaults(),
                            () -> clockReads.getAndIncrement() >= 13 ? 31_000_000_000L : 0L)) {
                NativeProtocolException timeout =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> executor.execute(List.of("PING")));
                assertTrue(timeout.getMessage().contains("timed out"));
                assertInstanceOf(NativeServerException.class, timeout.getCause());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void rejectsLateNativePipelineValidationWithTimeoutPrecedence() throws Exception {
        AtomicInteger clockReads = new AtomicInteger();
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    NativeFrame pipeline = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            pipeline.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            List.of(List.of("ok")));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.defaults(),
                            () -> clockReads.getAndIncrement() >= 14 ? 31_000_000_000L : 0L)) {
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        executor.pipelineAsync(
                                                        List.of(
                                                                List.of("ECHO", "one"),
                                                                List.of("ECHO", "two")))
                                                .get(1, TimeUnit.SECONDS));
                NativeProtocolException timeout =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertTrue(timeout.getMessage().contains("timed out"));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void cancellationWhileTheWriteIsUnderWayKeepsTheConnectionOnceItIsComplete() throws Exception {
        CountDownLatch releaseRead = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    assertTrue(releaseRead.await(5, TimeUnit.SECONDS));
                                    NativeFrame cancelled = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            cancelled.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "ignored");
                                    NativeFrame next = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            next.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            commandArgument(next));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.defaults())) {
                CompletableFuture<Object> cancelled =
                        executor.executeAsync(List.of("SET", "big", new byte[16 * 1024 * 1024]));
                assertTrue(executor.awaitDataWriteStartedForTesting(Duration.ofSeconds(5)));
                assertTrue(cancelled.cancel(false));
                releaseRead.countDown();

                assertEquals(
                        "still-usable",
                        text(
                                executor.executeAsync(List.of("ECHO", "still-usable"))
                                        .get(5, TimeUnit.SECONDS)));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            releaseRead.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    void cancellationClosesNativeTransportWhenTheWriteIsBlocked() throws Exception {
        CountDownLatch releaseRead = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served = serveBlockedNativeWrite(server, releaseRead, tasks);

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.defaults(),
                            System::nanoTime,
                            Duration.ofSeconds(30))) {
                executor.setSendBufferSizeForTesting(1_024);
                CompletableFuture<Object> request =
                        executor.executeAsync(
                                List.of("SET", "blocked", new byte[48 * 1024 * 1024]));
                assertTrue(executor.awaitDataWriteStartedForTesting(Duration.ofSeconds(5)));
                assertTrue(request.cancel(false));
                assertConnectionIsReplaced(executor, server);
                releaseRead.countDown();
                served.get(5, TimeUnit.SECONDS);
            }
        } finally {
            releaseRead.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    void deadlineClosesNativeTransportWhenTheWriteIsBlocked() throws Exception {
        AtomicBoolean expired = new AtomicBoolean();
        CountDownLatch releaseRead = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served = serveBlockedNativeWrite(server, releaseRead, tasks);

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.defaults(),
                            () -> expired.get() ? 31_000_000_000L : 0L,
                            Duration.ofMillis(50))) {
                executor.setSendBufferSizeForTesting(1_024);
                CompletableFuture<Object> request =
                        executor.executeAsync(
                                List.of("SET", "blocked", new byte[48 * 1024 * 1024]));
                assertTrue(executor.awaitDataWriteStartedForTesting(Duration.ofSeconds(5)));
                expired.set(true);
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
                NativeProtocolException timeout =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertEquals(RequestDelivery.UNKNOWN, timeout.delivery());
                expired.set(false);
                assertConnectionIsReplaced(executor, server);
                releaseRead.countDown();
                served.get(5, TimeUnit.SECONDS);
            }
        } finally {
            releaseRead.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    void classifiesSentAndQueuedRequestsSeparatelyWhenNativeTransportTerminates() throws Exception {
        CountDownLatch releaseRead = new CountDownLatch(1);
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served = serveBlockedNativeWrite(server, releaseRead, tasks);

            try (NativeExecutor executor =
                    NativeExecutor.connectWithOptions(
                            "ferric://127.0.0.1:" + server.getLocalPort(),
                            NativeTransportOptions.defaults(),
                            System::nanoTime,
                            Duration.ofSeconds(30))) {
                executor.setSendBufferSizeForTesting(1_024);
                CompletableFuture<Object> sent =
                        executor.executeAsync(
                                List.of("SET", "blocked", new byte[48 * 1024 * 1024]));
                assertTrue(executor.awaitDataWriteStartedForTesting(Duration.ofSeconds(5)));
                CompletableFuture<Object> queued = executor.executeAsync(List.of("PING"));
                closeExecutor(executor);

                ExecutionException sentFailure =
                        assertThrows(ExecutionException.class, () -> sent.get(5, TimeUnit.SECONDS));
                NativeProtocolException sentError =
                        assertInstanceOf(NativeProtocolException.class, sentFailure.getCause());
                assertEquals(RequestDelivery.UNKNOWN, sentError.delivery());

                ExecutionException queuedFailure =
                        assertThrows(
                                ExecutionException.class, () -> queued.get(5, TimeUnit.SECONDS));
                NativeProtocolException queuedError =
                        assertInstanceOf(NativeProtocolException.class, queuedFailure.getCause());
                assertEquals(RequestDelivery.NOT_SENT, queuedError.delivery());

                releaseRead.countDown();
                served.get(5, TimeUnit.SECONDS);
            }
        } finally {
            releaseRead.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    void drainsNativeGoAwayResponsesAndReconnectsSubsequentRequests() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket first = server.accept()) {
                                    NativeFrame hello = readRequest(first);
                                    writeResponse(
                                            first,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame request = readRequest(first);
                                    writeResponse(
                                            first,
                                            new NativeFrame.Identity(
                                                    0, NativeProtocol.OP_GOAWAY, 0),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            Map.of(
                                                    "reason",
                                                    "maintenance",
                                                    "grace_ms",
                                                    100L,
                                                    "reconnect",
                                                    true));
                                    writeResponse(
                                            first,
                                            request.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "before-goaway");
                                    first.setSoTimeout(2_000);
                                    assertEquals(-1, first.getInputStream().read());
                                }

                                try (Socket second = server.accept()) {
                                    NativeFrame hello = readRequest(second);
                                    writeResponse(
                                            second,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    NativeFrame request = readRequest(second);
                                    writeResponse(
                                            second,
                                            request.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "after-goaway");
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertEquals(
                        "before-goaway", text(executor.execute(List.of("PING", "before-goaway"))));
                Map<String, Object> event = objectMap(executor.pollEvent(Duration.ofSeconds(1)));
                assertEquals("maintenance", text(event.get("reason")));
                assertEquals(
                        "after-goaway", text(executor.execute(List.of("PING", "after-goaway"))));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({"false,true", "true,false", "true,true"})
    void goAwayReconnectUpdatesMaxRequestFrameBytesForPipelines(
            boolean pipelineFirst, boolean async) throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        int initialMaxFrameBytes = 16 * 1024 * 1024;
        int replacementMaxFrameBytes = 64 * 1024;
        AtomicInteger replacementLargestBody = new AtomicInteger();
        AtomicInteger replacementPipelineRequests = new AtomicInteger();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                serveGoAwayFirstConnection(server, initialMaxFrameBytes);
                                try (Socket second = server.accept()) {
                                    NativeFrame hello = readRequest(second);
                                    writeResponse(
                                            second,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            helloWithMaxFrame(replacementMaxFrameBytes));

                                    if (!pipelineFirst) {
                                        NativeFrame ping = readRequest(second);
                                        writeResponse(
                                                second,
                                                ping.identity(),
                                                0,
                                                NativeProtocol.STATUS_OK,
                                                "after-goaway");
                                    }

                                    serveEchoPipelineBatches(
                                            second,
                                            10,
                                            replacementPipelineRequests,
                                            replacementLargestBody);
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertEquals(initialMaxFrameBytes, executor.maxRequestFrameBytesForTesting());
                assertEquals(
                        "before-goaway", text(executor.execute(List.of("PING", "before-goaway"))));
                assertEquals(
                        "maintenance",
                        text(objectMap(executor.pollEvent(Duration.ofSeconds(1))).get("reason")));
                if (!pipelineFirst) {
                    assertEquals(
                            "after-goaway",
                            text(executor.execute(List.of("PING", "after-goaway"))));
                    assertEquals(
                            replacementMaxFrameBytes, executor.maxRequestFrameBytesForTesting());
                }

                List<List<Object>> commands = largeEchoPipeline(10, 20 * 1024);
                List<Object> answers =
                        async
                                ? executor.pipelineAsync(commands).get(5, TimeUnit.SECONDS)
                                : executor.pipeline(commands);
                assertEquals(10, answers.size());
                assertEquals(replacementMaxFrameBytes, executor.maxRequestFrameBytesForTesting());
                assertTrue(replacementPipelineRequests.get() > 1);
                assertTrue(
                        replacementLargestBody.get() <= replacementMaxFrameBytes,
                        "largest replacement body was " + replacementLargestBody.get());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void invalidPipelineAfterGoAwayFailsWithoutOpeningReplacementConnection() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        AtomicInteger acceptedConnections = new AtomicInteger();
        CountDownLatch invalidFailed = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                acceptedConnections.incrementAndGet();
                                serveGoAwayFirstConnection(server, 16 * 1024 * 1024);
                                assertTrue(invalidFailed.await(5, TimeUnit.SECONDS));
                                server.setSoTimeout(150);
                                try (Socket unexpected = server.accept()) {
                                    acceptedConnections.incrementAndGet();
                                    assertFalse(unexpected.isConnected());
                                } catch (SocketTimeoutException expected) {
                                    // Expected: invalid pipeline must not open a replacement
                                    // socket.
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertEquals(
                        "before-goaway", text(executor.execute(List.of("PING", "before-goaway"))));
                assertEquals(
                        "maintenance",
                        text(objectMap(executor.pollEvent(Duration.ofSeconds(1))).get("reason")));

                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        executor.pipelineAsync(List.of(List.of("PING"), List.of()))
                                                .get(5, TimeUnit.SECONDS));
                NativeProtocolException error =
                        assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertEquals(RequestDelivery.NOT_SENT, error.delivery());
                invalidFailed.countDown();
            } finally {
                invalidFailed.countDown();
            }
            served.get(5, TimeUnit.SECONDS);
            assertEquals(1, acceptedConnections.get());
        } finally {
            tasks.shutdownNow();
        }
    }

    private static void serveGoAwayFirstConnection(ServerSocket server, int maxFrameBytes)
            throws IOException {
        try (Socket first = server.accept()) {
            NativeFrame hello = readRequest(first);
            writeResponse(
                    first,
                    hello.identity(),
                    0,
                    NativeProtocol.STATUS_OK,
                    helloWithMaxFrame(maxFrameBytes));
            NativeFrame request = readRequest(first);
            writeGoAway(first);
            writeResponse(first, request.identity(), 0, NativeProtocol.STATUS_OK, "before-goaway");
            first.setSoTimeout(2_000);
            assertEquals(-1, first.getInputStream().read());
        }
    }

    private static List<List<Object>> largeEchoPipeline(int count, int payloadBytes) {
        byte[] payload = new byte[payloadBytes];
        List<List<Object>> commands = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            commands.add(List.of("ECHO", payload));
        }
        return commands;
    }

    private static void serveEchoPipelineBatches(
            Socket socket,
            int expectedCommands,
            AtomicInteger pipelineRequests,
            AtomicInteger largestBody)
            throws IOException {
        int totalAnswered = 0;
        while (totalAnswered < expectedCommands) {
            NativeFrame batch = readRequest(socket);
            assertEquals(NativeProtocol.OP_PIPELINE, batch.identity().opcode());
            pipelineRequests.incrementAndGet();
            largestBody.accumulateAndGet(batch.body().length, Math::max);
            List<Object> commands = list(map(batch.body()).get("commands"));
            List<Object> results =
                    java.util.Collections.nCopies(commands.size(), List.of("ok", "ECHO"));
            totalAnswered += commands.size();
            writeResponse(socket, batch.identity(), 0, NativeProtocol.STATUS_OK, results);
        }
    }

    @Test
    void initializeClampsServerMaxFrameBytesToMaxRequestBytes() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            helloWithMaxFrame(256L * 1024 * 1024));
                                    socket.setSoTimeout(2_000);
                                    socket.getInputStream().read();
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertEquals(64 * 1024 * 1024, executor.maxRequestFrameBytesForTesting());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void sendsFlowReleaseAsStructuredOpcode0x0261NotCommandExec() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame release = readRequest(socket);
                                    assertEquals(0x0261, release.identity().opcode());
                                    assertEquals(0, release.flags());
                                    Map<String, Object> body = map(release.body());
                                    assertEquals("flow-1", text(body.get("id")));
                                    assertEquals("lease-1", text(body.get("lease_token")));
                                    assertEquals(7L, body.get("fencing_token"));
                                    assertEquals(100L, body.get("now_ms"));
                                    assertEquals("p1", text(body.get("partition_key")));
                                    assertEquals(200L, body.get("run_at_ms"));
                                    assertEquals("deploy", text(body.get("reason")));
                                    assertEquals(7, body.size());
                                    writeResponse(
                                            socket,
                                            release.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "OK");
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                FerricStoreClient client = FerricStoreClient.fromExecutor(executor);
                client.release(
                        ReleaseOptions.builder("flow-1", "lease-1", 7)
                                .partitionKey("p1")
                                .runAtMs(200)
                                .reason("deploy")
                                .nowMs(100)
                                .build());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    private static Map<String, Object> helloWithMaxFrame(long maxFrameBytes) {
        return Map.of(
                "protocol",
                "ferricstore-native",
                "version",
                1L,
                "auth_required",
                false,
                "capabilities",
                Map.of(
                        "limits",
                        Map.of(
                                "max_response_bytes",
                                1024L * 1024,
                                "max_frame_bytes",
                                maxFrameBytes),
                        "response_codecs",
                        Map.of("compact_response_opcodes", Map.of())));
    }

    @Test
    void failsTransactionOnGoAwayWithoutOpeningAReplacementSession() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket base = server.accept()) {
                                    NativeFrame baseHello = readRequest(base);
                                    writeResponse(
                                            base,
                                            baseHello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    try (Socket session = server.accept()) {
                                        NativeFrame sessionHello = readRequest(session);
                                        writeResponse(
                                                session,
                                                sessionHello.identity(),
                                                0,
                                                NativeProtocol.STATUS_OK,
                                                hello(false, 4096));

                                        NativeFrame watch = readRequest(session);
                                        assertEquals(
                                                NativeProtocol.OP_COMMAND_EXEC,
                                                watch.identity().opcode());
                                        assertEquals(
                                                "WATCH", text(map(watch.body()).get("command")));
                                        writeResponse(
                                                session,
                                                watch.identity(),
                                                0,
                                                NativeProtocol.STATUS_OK,
                                                "OK");

                                        NativeFrame multi = readRequest(session);
                                        assertEquals(
                                                NativeProtocol.OP_COMMAND_EXEC,
                                                multi.identity().opcode());
                                        writeGoAway(session);
                                        session.setSoTimeout(2_000);
                                        assertEquals(-1, session.getInputStream().read());
                                    }
                                    server.setSoTimeout(500);
                                    assertThrows(SocketTimeoutException.class, server::accept);
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                FerricStoreClient client = FerricStoreClient.fromExecutor(executor);
                NativeProtocolException failure =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> client.transaction(List.of("watched")));
                assertEquals(RequestDelivery.UNKNOWN, failure.delivery());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void failsPubSubOnGoAwayWithoutOpeningAReplacementSession() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket base = server.accept()) {
                                    NativeFrame baseHello = readRequest(base);
                                    writeResponse(
                                            base,
                                            baseHello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    try (Socket session = server.accept()) {
                                        NativeFrame sessionHello = readRequest(session);
                                        writeResponse(
                                                session,
                                                sessionHello.identity(),
                                                0,
                                                NativeProtocol.STATUS_OK,
                                                hello(false, 4096));
                                        NativeFrame subscribe = readRequest(session);
                                        assertEquals(
                                                NativeProtocol.OP_COMMAND_EXEC,
                                                subscribe.identity().opcode());
                                        assertEquals(
                                                "SUBSCRIBE",
                                                text(map(subscribe.body()).get("command")));
                                        writeGoAway(session);
                                        session.setSoTimeout(2_000);
                                        assertEquals(-1, session.getInputStream().read());
                                    }
                                    server.setSoTimeout(500);
                                    assertThrows(SocketTimeoutException.class, server::accept);
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                FerricStoreClient client = FerricStoreClient.fromExecutor(executor);
                FerricStorePubSub pubsub = client.pubsubSession();
                NativeProtocolException failure =
                        assertThrows(
                                NativeProtocolException.class, () -> pubsub.subscribe("events"));
                assertEquals(RequestDelivery.UNKNOWN, failure.delivery());
                assertThrows(IllegalStateException.class, () -> pubsub.subscribe("other"));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void negotiatesAuthenticatesBeforeDataAndReassemblesChunkedResponses() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    assertEquals(
                                            new NativeFrame.Identity(
                                                    0,
                                                    NativeProtocol.OP_HELLO,
                                                    hello.identity().requestId()),
                                            hello.identity());
                                    assertEquals(
                                            "none", text(map(hello.body()).get("compression")));
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(true, 4096));

                                    NativeFrame auth = readRequest(socket);
                                    assertEquals(NativeProtocol.OP_AUTH, auth.identity().opcode());
                                    assertEquals(0, auth.identity().laneId());
                                    Map<String, Object> credentials = map(auth.body());
                                    assertEquals("sdk-user", text(credentials.get("username")));
                                    assertEquals("s:ecret", text(credentials.get("password")));
                                    writeResponse(
                                            socket,
                                            auth.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "OK");

                                    NativeFrame command = readRequest(socket);
                                    assertEquals(
                                            NativeProtocol.OP_COMMAND_EXEC,
                                            command.identity().opcode());
                                    assertTrue(command.identity().laneId() > 0);
                                    Map<String, Object> payload = map(command.body());
                                    assertEquals("GET", text(payload.get("command")));
                                    assertEquals("key", text(list(payload.get("args")).get(0)));

                                    byte[] body =
                                            responseBody(
                                                    NativeProtocol.STATUS_OK, new byte[] {1, 2, 3});
                                    int split = 3;
                                    writeRawResponse(
                                            socket,
                                            command.identity(),
                                            NativeProtocol.FLAG_MORE_CHUNKS,
                                            java.util.Arrays.copyOfRange(body, 0, split));
                                    writeRawResponse(
                                            socket,
                                            command.identity(),
                                            0,
                                            java.util.Arrays.copyOfRange(body, split, body.length));
                                }
                                return null;
                            });

            String password = URLEncoder.encode("s:ecret", StandardCharsets.UTF_8);
            try (NativeExecutor executor =
                    NativeExecutor.connect(
                            "ferric://sdk-user:"
                                    + password
                                    + "@127.0.0.1:"
                                    + server.getLocalPort())) {
                assertArrayEquals(
                        new byte[] {1, 2, 3}, (byte[]) executor.execute(List.of("GET", "key")));
                assertEquals(4096, executor.negotiatedCapabilities().maxResponseBytes());
                assertEquals(
                        "kv_mget_v1",
                        executor.negotiatedCapabilities().compactResponseCodecs().get(0x0104));
            }
            served.get();
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void sendsFlowQueriesThroughTheDedicatedTypedOpcode() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame query = readRequest(socket);
                                    assertEquals(
                                            NativeProtocol.OP_FLOW_QUERY,
                                            query.identity().opcode());
                                    assertTrue(query.identity().laneId() > 0);
                                    Map<String, Object> payload = map(query.body());
                                    assertEquals("FQL1", text(payload.get("version")));
                                    assertEquals(
                                            "FROM runs WHERE partition_key = @partition RETURN COUNT",
                                            text(payload.get("query")));
                                    Map<String, Object> params = objectMap(payload.get("params"));
                                    assertEquals("tenant-a", text(params.get("partition")));
                                    assertEquals(7L, params.get("minimum"));
                                    writeResponse(
                                            socket,
                                            query.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            Map.of(
                                                    "version",
                                                    "ferric.flow.query.result/v1",
                                                    "result",
                                                    Map.of("kind", "count", "value", 1L)));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                Object response =
                        executor.flowQuery(
                                "FROM runs WHERE partition_key = @partition RETURN COUNT",
                                Map.of("partition", "tenant-a", "minimum", 7L));
                assertEquals(1L, objectMap(objectMap(response).get("result")).get("value"));
            }
            served.get();
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void sendsStructuredOnlyFlowCommandsThroughTheirCataloguedOpcode() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame mget = readRequest(socket);
                                    assertEquals(0x020C, mget.identity().opcode());
                                    assertEquals(NativeProtocol.FLAG_CUSTOM_PAYLOAD, mget.flags());
                                    ByteBuffer mgetBody =
                                            ByteBuffer.wrap(mget.body())
                                                    .order(ByteOrder.BIG_ENDIAN);
                                    assertEquals(0x9D, Byte.toUnsignedInt(mgetBody.get()));
                                    assertEquals(1024L, mgetBody.getLong());
                                    assertEquals(3, mgetBody.getInt());
                                    List<String> refs =
                                            List.of(
                                                    readLengthPrefixedUtf8(mgetBody),
                                                    readLengthPrefixedUtf8(mgetBody),
                                                    readLengthPrefixedUtf8(mgetBody));
                                    assertEquals(List.of("ref-a", "ref-b", "ref-missing"), refs);
                                    assertFalse(mgetBody.hasRemaining());
                                    writeRawResponse(
                                            socket,
                                            mget.identity(),
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                            compactMgetBody("one", null, "two"));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertEquals(
                        java.util.Arrays.asList("one", null, "two"),
                        list(
                                        executor.execute(
                                                List.of(
                                                        "FLOW.VALUE.MGET",
                                                        "ref-a",
                                                        "ref-b",
                                                        "ref-missing",
                                                        "MAX_BYTES",
                                                        1024L)))
                                .stream()
                                .map(value -> value == null ? null : text(value))
                                .toList());
            }
            served.get();
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void sendsCompatibleFlowManyMutationsWithTheirCompactTypedOpcodes() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));

                                    NativeFrame transition = readRequest(socket);
                                    assertEquals(0x0211, transition.identity().opcode());
                                    assertEquals(
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD, transition.flags());
                                    assertEquals(0x9C, Byte.toUnsignedInt(transition.body()[0]));
                                    writeResponse(
                                            socket,
                                            transition.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "OK");

                                    NativeFrame complete = readRequest(socket);
                                    assertEquals(0x0210, complete.identity().opcode());
                                    assertEquals(
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD, complete.flags());
                                    assertEquals(0x93, Byte.toUnsignedInt(complete.body()[0]));
                                    writeRawResponse(
                                            socket,
                                            complete.identity(),
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                            compactOkListBody(1));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertEquals(
                        "OK",
                        text(
                                executor.execute(
                                        List.of(
                                                "FLOW.TRANSITION_MANY",
                                                "MIXED",
                                                "running",
                                                "done",
                                                "NOW",
                                                100L,
                                                "INDEPENDENT",
                                                true,
                                                "RETURN",
                                                "OK_ON_SUCCESS",
                                                "ITEMS",
                                                "a",
                                                "p1",
                                                1L,
                                                "lease-a"))));
                List<Object> completed =
                        list(
                                executor.execute(
                                        List.of(
                                                "FLOW.COMPLETE_MANY",
                                                "MIXED",
                                                "NOW",
                                                100L,
                                                "INDEPENDENT",
                                                true,
                                                "RETURN",
                                                "OK_ON_SUCCESS",
                                                "ITEMS",
                                                "a",
                                                "p1",
                                                "lease-a",
                                                1L)));
                assertEquals("OK", text(completed.get(0)));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void rejectsMissing08HelloCapabilitiesWithoutSendingADataCommand() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            Map.of(
                                                    "protocol",
                                                    "ferricstore-native",
                                                    "version",
                                                    1L,
                                                    "capabilities",
                                                    Map.of(
                                                            "limits",
                                                            Map.of("max_response_bytes", 4096L))));
                                }
                                return null;
                            });

            NativeProtocolException error =
                    assertThrows(
                            NativeProtocolException.class,
                            () ->
                                    NativeExecutor.connect(
                                            "ferric://127.0.0.1:" + server.getLocalPort()));
            assertTrue(error.getMessage().contains("minimum 0.8.0 HELLO contract"));
            served.get();
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void appliesNegotiatedResponseLimitBeforeAllocatingTheNextFrame() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 32));
                                    NativeFrame command = readRequest(socket);
                                    writeResponseHeader(socket, command.identity(), 0, 33);
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                NativeProtocolException error =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> executor.execute(List.of("GET", "key")));
                assertTrue(error.getMessage().contains("max_response_bytes"), error::getMessage);
            }
            served.get();
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void malformedResponseFailsTheRemovedRequestWithoutWaitingForItsTimeout() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    NativeFrame command = readRequest(socket);
                                    writeRawResponse(
                                            socket,
                                            command.identity(),
                                            0,
                                            new byte[] {0, 0, (byte) 0xff});
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                CompletableFuture<Object> response = executor.executeAsync(List.of("PING"));
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> response.get(1, TimeUnit.SECONDS));
                assertInstanceOf(NativeProtocolException.class, failure.getCause());
                assertTrue(failure.getCause().getMessage().contains("unknown tag"));
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void malformedCompactResponseFailsTheRemovedRequestWithoutWaitingForItsTimeout()
            throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        CountDownLatch allowServerClose = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    NativeFrame pipeline = readRequest(socket);
                                    writeRawResponse(
                                            socket,
                                            pipeline.identity(),
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                            new byte[] {0, 0, (byte) 0x95});
                                    assertTrue(allowServerClose.await(2, TimeUnit.SECONDS));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                CompletableFuture<List<Object>> response =
                        executor.pipelineAsync(List.of(List.of("GET", "key")));
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> response.get(1, TimeUnit.SECONDS));
                assertInstanceOf(NativeProtocolException.class, failure.getCause());
            }
            allowServerClose.countDown();
            served.get(5, TimeUnit.SECONDS);
        } finally {
            allowServerClose.countDown();
            tasks.shutdownNow();
        }
    }

    @Test
    void retriesOnlyWhenTheServerMarksBusyOrRerouteRetryableAndSafe() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    NativeFrame first = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            first.identity(),
                                            0,
                                            NativeProtocol.STATUS_BUSY,
                                            Map.of(
                                                    "message",
                                                    "busy",
                                                    "retryable",
                                                    true,
                                                    "safe_to_retry",
                                                    true,
                                                    "retry_after_ms",
                                                    0L));
                                    NativeFrame retried = readRequest(socket);
                                    Map<String, Object> firstPayload = map(first.body());
                                    Map<String, Object> retriedPayload = map(retried.body());
                                    assertEquals(
                                            text(firstPayload.get("command")),
                                            text(retriedPayload.get("command")));
                                    assertEquals(
                                            text(list(firstPayload.get("args")).get(0)),
                                            text(list(retriedPayload.get("args")).get(0)));
                                    writeResponse(
                                            socket,
                                            retried.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "OK");

                                    NativeFrame unsafe = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            unsafe.identity(),
                                            0,
                                            NativeProtocol.STATUS_REROUTE,
                                            Map.of(
                                                    "message",
                                                    "unsafe",
                                                    "retryable",
                                                    true,
                                                    "safe_to_retry",
                                                    false,
                                                    "retry_after_ms",
                                                    0L));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                assertEquals("OK", text(executor.execute(List.of("PING.DATA", "key"))));
                NativeServerException error =
                        assertThrows(
                                NativeServerException.class,
                                () -> executor.execute(List.of("SET", "key", "value")));
                assertEquals(true, error.retryable());
                assertEquals(false, error.safeToRetry());
            }
            served.get();
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void throwsTypedErrorsFromSingleAsynchronousAndPipelinedCommands() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        Map<String, Object> stale = Map.of("code", "error", "message", "ERR stale flow lease");
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    for (int count = 0; count < 2; count++) {
                                        NativeFrame request = readRequest(socket);
                                        writeResponse(
                                                socket,
                                                request.identity(),
                                                0,
                                                NativeProtocol.STATUS_ERROR,
                                                stale);
                                    }
                                    NativeFrame pipeline = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            pipeline.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            List.of(List.of("ok", "OK"), List.of("error", stale)));
                                    NativeFrame busy = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            busy.identity(),
                                            0,
                                            NativeProtocol.STATUS_BUSY,
                                            Map.of(
                                                    "message",
                                                    "shard queue is full",
                                                    "retryable",
                                                    false,
                                                    "retry_after_ms",
                                                    100L));
                                }
                                return null;
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                List<Object> command = List.of("SET", "key", "value");
                StaleLeaseException single =
                        assertThrows(StaleLeaseException.class, () -> executor.execute(command));
                NativeServerException answer =
                        assertInstanceOf(NativeServerException.class, single.getCause());
                assertEquals(NativeProtocol.STATUS_ERROR, answer.status());
                ExecutionException later =
                        assertThrows(
                                ExecutionException.class,
                                () -> executor.executeAsync(command).get(2, TimeUnit.SECONDS));
                assertInstanceOf(StaleLeaseException.class, later.getCause());
                ExecutionException pipelined =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        executor.pipelineAsync(List.of(command, command))
                                                .get(2, TimeUnit.SECONDS));
                assertInstanceOf(StaleLeaseException.class, pipelined.getCause());
                OverloadedException busy =
                        assertThrows(OverloadedException.class, () -> executor.execute(command));
                assertEquals(100L, busy.retryAfterMs());
            }
            served.get(2, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void neverReplaysACommandAfterTheConnectionDropsWithAnUnknownOutcome() throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Integer> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = readRequest(socket);
                                    writeResponse(
                                            socket,
                                            hello.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello(false, 4096));
                                    readRequest(socket);
                                    return 1;
                                }
                            });

            try (NativeExecutor executor =
                    NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                NativeProtocolException error =
                        assertThrows(
                                NativeProtocolException.class,
                                () -> executor.execute(List.of("SET", "key", "value")));
                assertTrue(error.getMessage().contains("outcome is unknown"));
            }
            assertEquals(1, served.get());
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void requiresFerricNativeUris() {
        IllegalArgumentException error =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> NativeExecutor.connect("redis://127.0.0.1:6379"));
        assertTrue(error.getMessage().contains("ferric:// or ferrics://"));
    }

    @Test
    void boundsNativeRetryDelayByTheRemainingAbsoluteDeadline() {
        assertEquals(5_000_000L, NativeExecutor.boundedRetryDelayNanos(60_000L, 5_000_000L));
        assertEquals(
                TimeUnit.MILLISECONDS.toNanos(25),
                NativeExecutor.boundedRetryDelayNanos(25L, TimeUnit.SECONDS.toNanos(1)));
    }

    static Map<String, Object> hello(boolean authRequired, int maxResponseBytes) {
        Map<String, Object> codecs = new LinkedHashMap<>();
        codecs.put("flow_query_result_v1", List.of(0x0100L));
        codecs.put("kv_mget_v1", List.of(0x0104L, 0x020CL));
        codecs.put("ok_list_v1", List.of(0x0102L, 0x0105L, 0x020FL, 0x0210L));
        codecs.put("pipeline_v1", List.of((long) NativeProtocol.OP_PIPELINE));
        return Map.of(
                "protocol",
                "ferricstore-native",
                "version",
                1L,
                "auth_required",
                authRequired,
                "capabilities",
                Map.of(
                        "limits", Map.of("max_response_bytes", (long) maxResponseBytes),
                        "response_codecs", Map.of("compact_response_opcodes", codecs)));
    }

    private static NativeEndpoint endpoint(boolean tls) {
        return new NativeEndpoint("example.test", tls ? 6389 : 6388, tls, "default", null);
    }

    private static final class StubSocketFactory implements NativeExecutor.NativeSocketFactory {
        private final Socket raw;
        private final Socket tls;
        private final IOException tlsFailure;

        private StubSocketFactory(Socket raw, Socket tls, IOException tlsFailure) {
            this.raw = raw;
            this.tls = tls;
            this.tlsFailure = tlsFailure;
        }

        @Override
        public Socket openRaw() {
            return raw;
        }

        @Override
        public Socket createTls(Socket ignored, NativeEndpoint endpoint, SSLContext context)
                throws IOException {
            if (tlsFailure != null) {
                throw tlsFailure;
            }
            return tls;
        }
    }

    private static final class TrackingSocket extends Socket {
        private final String name;
        private final List<String> closeOrder;
        private final IOException connectFailure;
        private final boolean equalToSockets;
        private final IOException closeFailure;
        private final AtomicInteger closeCalls = new AtomicInteger();

        private TrackingSocket(String name, List<String> closeOrder, IOException connectFailure) {
            this(name, closeOrder, connectFailure, false, null);
        }

        private TrackingSocket(
                String name,
                List<String> closeOrder,
                IOException connectFailure,
                boolean equalToSockets) {
            this(name, closeOrder, connectFailure, equalToSockets, null);
        }

        private TrackingSocket(
                String name,
                List<String> closeOrder,
                IOException connectFailure,
                boolean equalToSockets,
                IOException closeFailure) {
            this.name = name;
            this.closeOrder = closeOrder;
            this.connectFailure = connectFailure;
            this.equalToSockets = equalToSockets;
            this.closeFailure = closeFailure;
        }

        @Override
        public void connect(SocketAddress endpoint, int timeout) throws IOException {
            if (connectFailure != null) {
                throw connectFailure;
            }
        }

        @Override
        public void setTcpNoDelay(boolean on) {}

        @Override
        public void close() throws IOException {
            closeCalls.incrementAndGet();
            closeOrder.add(name);
            super.close();
            if (closeFailure != null) {
                throw closeFailure;
            }
        }

        @Override
        public boolean equals(Object other) {
            return equalToSockets && other instanceof Socket;
        }

        @Override
        public int hashCode() {
            return equalToSockets ? 1 : System.identityHashCode(this);
        }

        private int closeCalls() {
            return closeCalls.get();
        }
    }

    private static final class TrackingSslSocket extends SSLSocket {
        private final String name;
        private final List<String> closeOrder;
        private final IOException handshakeFailure;
        private final IOException closeFailure;
        private final AtomicInteger closeCalls = new AtomicInteger();

        private TrackingSslSocket(
                String name, List<String> closeOrder, IOException handshakeFailure) {
            this(name, closeOrder, handshakeFailure, null);
        }

        private TrackingSslSocket(
                String name,
                List<String> closeOrder,
                IOException handshakeFailure,
                IOException closeFailure) {
            this.name = name;
            this.closeOrder = closeOrder;
            this.handshakeFailure = handshakeFailure;
            this.closeFailure = closeFailure;
        }

        @Override
        public String[] getSupportedCipherSuites() {
            return new String[0];
        }

        @Override
        public String[] getEnabledCipherSuites() {
            return new String[0];
        }

        @Override
        public void setEnabledCipherSuites(String[] suites) {}

        @Override
        public String[] getSupportedProtocols() {
            return new String[0];
        }

        @Override
        public String[] getEnabledProtocols() {
            return new String[0];
        }

        @Override
        public void setEnabledProtocols(String[] protocols) {}

        @Override
        public SSLSession getSession() {
            return null;
        }

        @Override
        public void addHandshakeCompletedListener(HandshakeCompletedListener listener) {}

        @Override
        public void removeHandshakeCompletedListener(HandshakeCompletedListener listener) {}

        @Override
        public void startHandshake() throws IOException {
            if (handshakeFailure != null) {
                throw handshakeFailure;
            }
        }

        @Override
        public void setUseClientMode(boolean mode) {}

        @Override
        public boolean getUseClientMode() {
            return true;
        }

        @Override
        public void setNeedClientAuth(boolean need) {}

        @Override
        public boolean getNeedClientAuth() {
            return false;
        }

        @Override
        public void setWantClientAuth(boolean want) {}

        @Override
        public boolean getWantClientAuth() {
            return false;
        }

        @Override
        public void setEnableSessionCreation(boolean flag) {}

        @Override
        public boolean getEnableSessionCreation() {
            return true;
        }

        @Override
        public SSLParameters getSSLParameters() {
            return new SSLParameters();
        }

        @Override
        public void setSSLParameters(SSLParameters params) {}

        @Override
        public void setSoTimeout(int timeout) {}

        @Override
        public void close() throws IOException {
            closeCalls.incrementAndGet();
            closeOrder.add(name);
            super.close();
            if (closeFailure != null) {
                throw closeFailure;
            }
        }

        private int closeCalls() {
            return closeCalls.get();
        }
    }

    private static String commandArgument(NativeFrame frame) {
        Map<String, Object> payload = map(frame.body());
        assertEquals("ECHO", text(payload.get("command")));
        return text(list(payload.get("args")).get(0));
    }

    private static List<Object> flowCreate(String id) {
        return List.of(
                "FLOW.CREATE",
                id,
                "TYPE",
                "type",
                "STATE",
                "queued",
                "NOW",
                123L,
                "RUN_AT",
                123L,
                "PRIORITY",
                0);
    }

    private static List<Object> flowCreate(String id, byte[] payload) {
        return List.of(
                "FLOW.CREATE",
                id,
                "TYPE",
                "type",
                "STATE",
                "queued",
                "NOW",
                123L,
                "PAYLOAD",
                payload,
                "RUN_AT",
                123L,
                "PRIORITY",
                0);
    }

    static NativeFrame readRequest(Socket socket) throws IOException {
        byte[] header = socket.getInputStream().readNBytes(NativeProtocol.HEADER_BYTES);
        assertEquals(NativeProtocol.HEADER_BYTES, header.length);
        ByteBuffer input = ByteBuffer.wrap(header).order(ByteOrder.BIG_ENDIAN);
        byte[] magic = new byte[NativeProtocol.MAGIC.length];
        input.get(magic);
        assertArrayEquals(NativeProtocol.MAGIC, magic);
        assertEquals(NativeProtocol.REQUEST_VERSION, Byte.toUnsignedInt(input.get()));
        int flags = Byte.toUnsignedInt(input.get());
        long laneId = Integer.toUnsignedLong(input.getInt());
        int opcode = Short.toUnsignedInt(input.getShort());
        long requestId = input.getLong();
        int length = input.getInt();
        assertTrue(length >= 0);
        byte[] body = socket.getInputStream().readNBytes(length);
        assertEquals(length, body.length);
        return new NativeFrame(new NativeFrame.Identity(laneId, opcode, requestId), flags, body);
    }

    static void writeResponse(
            Socket socket, NativeFrame.Identity identity, int flags, int status, Object value)
            throws IOException {
        writeRawResponse(socket, identity, flags, responseBody(status, value));
    }

    private static void writeGoAway(Socket socket) throws IOException {
        writeResponse(
                socket,
                new NativeFrame.Identity(0, NativeProtocol.OP_GOAWAY, 0),
                0,
                NativeProtocol.STATUS_OK,
                Map.of("reason", "maintenance", "grace_ms", 0L));
    }

    private static void writeRawResponse(
            Socket socket, NativeFrame.Identity identity, int flags, byte[] body)
            throws IOException {
        writeResponseHeader(socket, identity, flags, body.length);
        socket.getOutputStream().write(body);
        socket.getOutputStream().flush();
    }

    private static void writeResponseHeader(
            Socket socket, NativeFrame.Identity identity, int flags, int bodyLength)
            throws IOException {
        ByteBuffer header =
                ByteBuffer.allocate(NativeProtocol.HEADER_BYTES).order(ByteOrder.BIG_ENDIAN);
        header.put(NativeProtocol.MAGIC);
        header.put((byte) NativeProtocol.RESPONSE_VERSION);
        header.put((byte) flags);
        header.putInt((int) identity.laneId());
        header.putShort((short) identity.opcode());
        header.putLong(identity.requestId());
        header.putInt(bodyLength);
        socket.getOutputStream().write(header.array());
        socket.getOutputStream().flush();
    }

    private static byte[] responseBody(int status, Object value) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeShort(status);
            output.write(NativeValueCodec.encode(value, 64 * 1024));
        }
        return bytes.toByteArray();
    }

    private static byte[] compactMgetBody(String... values) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeShort(NativeProtocol.STATUS_OK);
            output.writeByte(0x83);
            output.writeInt(values.length);
            for (String value : values) {
                if (value == null) {
                    output.writeByte(0);
                } else {
                    byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
                    output.writeByte(1);
                    output.writeInt(encoded.length);
                    output.write(encoded);
                }
            }
        }
        return bytes.toByteArray();
    }

    private static byte[] compactPipelineBody(byte[]... values) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeShort(NativeProtocol.STATUS_OK);
            output.writeByte(0x95);
            output.writeInt(values.length);
            for (byte[] value : values) {
                output.writeByte(0);
                if (value == null) {
                    output.writeByte(0);
                } else {
                    output.writeByte(1);
                    output.writeInt(value.length);
                    output.write(value);
                }
            }
        }
        return bytes.toByteArray();
    }

    private static byte[] compactOkListBody(int count) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeShort(NativeProtocol.STATUS_OK);
            output.writeByte(0x81);
            output.writeInt(count);
        }
        return bytes.toByteArray();
    }

    private static List<Object> pipelineResults(int start, int count) {
        List<Object> results = new ArrayList<>(count);
        for (int index = start; index < start + count; index++) {
            results.add(List.of("ok", "result-" + index));
        }
        return results;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(byte[] body) {
        return (Map<String, Object>) NativeValueCodec.decode(body);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> objectMap(Object value) {
        return (Map<String, Object>) value;
    }

    @SuppressWarnings("unchecked")
    private static List<Object> list(Object value) {
        return (List<Object>) value;
    }

    private static String text(Object value) {
        assertInstanceOf(byte[].class, value);
        return new String((byte[]) value, StandardCharsets.UTF_8);
    }

    private static Future<Void> serveBlockedNativeWrite(
            ServerSocket server, CountDownLatch releaseRead, ExecutorService tasks) {
        return tasks.submit(
                () -> {
                    try (Socket socket = server.accept()) {
                        socket.setReceiveBufferSize(1_024);
                        NativeFrame hello = readRequest(socket);
                        writeResponse(
                                socket,
                                hello.identity(),
                                0,
                                NativeProtocol.STATUS_OK,
                                hello(false, 4096));
                        assertTrue(releaseRead.await(5, TimeUnit.SECONDS));
                        byte[] buffer = new byte[8_192];
                        int read;
                        while ((read = socket.getInputStream().read(buffer)) != -1) {
                            assertTrue(read > 0);
                        }
                    }
                    return null;
                });
    }

    /** The next request opens a new connection, though the peer of the old one has read nothing. */
    private static void assertConnectionIsReplaced(NativeExecutor executor, ServerSocket server)
            throws IOException {
        server.setSoTimeout(100);
        for (int attempt = 1; ; attempt++) {
            executor.executeAsync(List.of("ECHO", "next"));
            try {
                server.accept().close();
                return;
            } catch (SocketTimeoutException stillTheOldOne) {
                assertTrue(attempt < 50, "the blocked connection was not replaced");
            }
        }
    }

    private static void closeExecutor(NativeExecutor executor) {
        executor.close();
    }

    @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
    private static void replaceRetryExecutor(
            NativeExecutor executor, ScheduledExecutorService replacement)
            throws ReflectiveOperationException {
        Field retryExecutor = NativeExecutor.class.getDeclaredField("retryExecutor");
        retryExecutor.setAccessible(true);
        ScheduledExecutorService original = (ScheduledExecutorService) retryExecutor.get(executor);
        retryExecutor.set(executor, replacement);
        original.shutdownNow();
    }

    @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
    private static Set<?> retryOperations(NativeExecutor executor) {
        try {
            Field retryOperations = NativeExecutor.class.getDeclaredField("retryOperations");
            retryOperations.setAccessible(true);
            return (Set<?>) retryOperations.get(executor);
        } catch (ReflectiveOperationException error) {
            throw new AssertionError("failed to inspect retry operations", error);
        }
    }

    private static boolean awaitCondition(java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.yield();
        }
        return condition.getAsBoolean();
    }

    private static String readLengthPrefixedUtf8(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.getInt()];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static final class RecordingScheduledExecutor extends ScheduledThreadPoolExecutor {
        private final CountDownLatch scheduled = new CountDownLatch(1);
        private final AtomicReference<ScheduledFuture<?>> lastScheduled = new AtomicReference<>();

        private RecordingScheduledExecutor() {
            super(
                    1,
                    runnable -> {
                        Thread thread = new Thread(runnable, "ferricstore-native-test-retry");
                        thread.setDaemon(true);
                        return thread;
                    });
            setRemoveOnCancelPolicy(true);
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            ScheduledFuture<?> future = super.schedule(command, delay, unit);
            lastScheduled.set(future);
            scheduled.countDown();
            return future;
        }
    }
}
