package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

final class FlowQueryExceptionTest {
    @Test
    void decodesFullStructuredQueryErrorOverNativeWireProtocol() throws Exception {
        Map<String, Object> context = new LinkedHashMap<>();
        context.put("token", ",");
        context.put("expected", Arrays.asList("identifier", null));
        Map<String, Object> serverError = new LinkedHashMap<>();
        serverError.put("code", "invalid_syntax");
        serverError.put("message", "ERR FQL1 invalid syntax");
        serverError.put("detail", "Expected a field name.");
        serverError.put("hint", "Remove the trailing comma.");
        serverError.put("position", Map.of("byte", 12L, "line", 2L, "column", 7L));
        serverError.put("context", context);
        serverError.put("retryable", false);
        serverError.put("safe_to_retry", false);
        serverError.put("retry_after_ms", 0L);

        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<Void> served =
                    serveNativeResponses(
                            server,
                            tasks,
                            List.of(
                                    new NativeReply(NativeProtocol.STATUS_BAD_REQUEST, serverError),
                                    new NativeReply(NativeProtocol.STATUS_BAD_REQUEST, serverError),
                                    new NativeReply(
                                            NativeProtocol.STATUS_ERROR,
                                            Map.of(
                                                    "code",
                                                    "index_not_found",
                                                    "message",
                                                    "ERR unknown query index",
                                                    "detail",
                                                    "Index 'missing' does not exist.",
                                                    "hint",
                                                    "Call FLOW.QUERY.INDEXES without an id."))));

            try (FerricStoreClient client =
                    FerricStoreClient.connect(
                            "ferric://127.0.0.1:" + server.getLocalPort(), new StringCodec())) {
                FlowQueryException syncError =
                        assertThrows(
                                FlowQueryException.class,
                                () -> client.flowQuery("FROM runs WHERE ,", null));
                assertEquals("invalid_syntax", syncError.code());
                assertEquals("ERR FQL1 invalid syntax", syncError.serverMessage());
                assertEquals("Expected a field name.", syncError.detail());
                assertEquals("Remove the trailing comma.", syncError.hint());
                assertEquals(new FlowQueryErrorPosition(12, 2, 7), syncError.position());
                assertEquals(",", syncError.context().get("token"));
                assertEquals(
                        Arrays.asList("identifier", null), syncError.context().get("expected"));
                assertEquals(Boolean.FALSE, syncError.retryable());
                assertEquals(Boolean.FALSE, syncError.safeToRetry());
                assertEquals(0L, syncError.retryAfterMs());
                assertEquals("invalid_syntax", syncError.raw().get("code"));
                assertEquals(RequestDelivery.REJECTED, syncError.delivery());
                assertInstanceOf(NativeServerException.class, syncError.getCause());
                assertEquals(
                        "ERR FQL1 invalid syntax [invalid_syntax] at line 2, column 7, byte 12"
                                + " — Expected a field name. Hint: Remove the trailing comma.",
                        syncError.getMessage());
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> syncError.context().put("x", "y"));
                assertThrows(
                        UnsupportedOperationException.class, () -> syncError.raw().put("x", "y"));

                CompletionException asyncFailure =
                        assertThrows(
                                CompletionException.class,
                                () -> client.flowQueryAsync("FROM runs WHERE ,", null).join());
                FlowQueryException asyncError =
                        assertInstanceOf(FlowQueryException.class, asyncFailure.getCause());
                assertEquals("invalid_syntax", asyncError.code());
                assertEquals(new FlowQueryErrorPosition(12, 2, 7), asyncError.position());

                FlowQueryException indexError =
                        assertThrows(
                                FlowQueryException.class,
                                () -> client.flowInsights().queryIndexes("missing"));
                assertEquals("index_not_found", indexError.code());
                assertEquals("ERR unknown query index", indexError.serverMessage());
                assertEquals("Index 'missing' does not exist.", indexError.detail());
                assertEquals("Call FLOW.QUERY.INDEXES without an id.", indexError.hint());
                assertNull(indexError.position());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void decodesNestedHttpErrorEnvelopeForSyncAsyncAndQueryIndexes() throws Exception {
        byte[] queryErrorBody =
                ("{\"encoding\":\"ferricstore-json-v1\",\"results\":[{\"status\":\"error\","
                                + "\"error\":{\"code\":\"unsupported_query_shape\","
                                + "\"message\":\"ERR FQL1 query shape is not supported\","
                                + "\"detail\":\"Collection queries require partition_key = @param.\","
                                + "\"hint\":\"Add WHERE partition_key = @partition.\","
                                + "\"position\":{\"byte\":11,\"line\":1,\"column\":11},"
                                + "\"context\":{\"supported_fields\":[\"partition_key\",\"run_id\"]},"
                                + "\"retryable\":false,\"safe_to_retry\":false,\"retry_after_ms\":0}}]}")
                        .getBytes(StandardCharsets.UTF_8);
        byte[] indexErrorBody =
                ("{\"encoding\":\"ferricstore-json-v1\",\"results\":[{\"status\":\"error\","
                                + "\"error\":{\"code\":\"query_storage_unavailable\","
                                + "\"message\":\"ERR Flow query storage is unavailable\","
                                + "\"retryable\":true,\"safe_to_retry\":true,\"retry_after_ms\":250}}]}")
                        .getBytes(StandardCharsets.UTF_8);

        List<byte[]> responses =
                new ArrayList<>(List.of(queryErrorBody, queryErrorBody, indexErrorBody));
        HttpServer server =
                HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    exchange.getRequestBody().readAllBytes();
                    byte[] body;
                    synchronized (responses) {
                        body = responses.remove(0);
                    }
                    exchange.getResponseHeaders().add("content-type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                });
        server.start();
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        try (FerricStoreClient client =
                FerricStoreClient.connect(
                        url, new StringCodec(), HttpTransportOptions.defaults())) {
            FlowQueryException syncError =
                    assertThrows(
                            FlowQueryException.class,
                            () ->
                                    client.flowQuery(
                                            "FROM runs ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
                                            Map.of()));
            assertEquals("unsupported_query_shape", syncError.code());
            assertEquals("ERR FQL1 query shape is not supported", syncError.serverMessage());
            assertEquals("Collection queries require partition_key = @param.", syncError.detail());
            assertEquals("Add WHERE partition_key = @partition.", syncError.hint());
            assertEquals(new FlowQueryErrorPosition(11, 1, 11), syncError.position());
            assertEquals(
                    List.of("partition_key", "run_id"),
                    syncError.context().get("supported_fields"));
            assertEquals(Boolean.FALSE, syncError.retryable());
            assertEquals(Boolean.FALSE, syncError.safeToRetry());
            assertEquals(0L, syncError.retryAfterMs());
            assertEquals("unsupported_query_shape", syncError.raw().get("code"));
            assertInstanceOf(HttpCommandException.class, syncError.getCause());
            assertEquals(
                    "ERR FQL1 query shape is not supported [unsupported_query_shape]"
                            + " at line 1, column 11, byte 11"
                            + " — Collection queries require partition_key = @param."
                            + " Hint: Add WHERE partition_key = @partition.",
                    syncError.getMessage());

            CompletionException asyncFailure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    client.flowQueryAsync(
                                                    "FROM runs ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
                                                    null)
                                            .join());
            FlowQueryException asyncError =
                    assertInstanceOf(FlowQueryException.class, asyncFailure.getCause());
            assertEquals("unsupported_query_shape", asyncError.code());
            assertEquals(syncError.getMessage(), asyncError.getMessage());

            FlowQueryException indexError =
                    assertThrows(
                            FlowQueryException.class, () -> client.flowInsights().queryIndexes());
            assertEquals("query_storage_unavailable", indexError.code());
            assertEquals("ERR Flow query storage is unavailable", indexError.serverMessage());
            assertNull(indexError.detail());
            assertNull(indexError.hint());
            assertNull(indexError.position());
            assertEquals(Map.of(), indexError.context());
            assertEquals(Boolean.TRUE, indexError.retryable());
            assertEquals(Boolean.TRUE, indexError.safeToRetry());
            assertEquals(250L, indexError.retryAfterMs());
            assertEquals(RequestDelivery.REJECTED, indexError.delivery());
            assertEquals(
                    "ERR Flow query storage is unavailable [query_storage_unavailable]",
                    indexError.getMessage());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void formatsMessageCleanlyForAllOptionalDiagnosticCombinations() {
        FlowQueryException minimal =
                new FlowQueryException(
                        "query_cursor_expired",
                        "ERR Flow query cursor expired",
                        null,
                        null,
                        null,
                        null,
                        false,
                        false,
                        0L,
                        null,
                        null);
        assertEquals("ERR Flow query cursor expired [query_cursor_expired]", minimal.getMessage());
        assertEquals(Map.of(), minimal.context());
        assertEquals(Map.of(), minimal.raw());
        assertEquals(RequestDelivery.UNKNOWN, minimal.delivery());

        FlowQueryException detailAndHint =
                new FlowQueryException(
                        "unsupported_query_shape",
                        "ERR FQL1 query shape is not supported",
                        "Missing partition_key predicate.",
                        "Add partition_key = @partition.",
                        null,
                        Map.of(),
                        null,
                        null,
                        null,
                        Map.of(),
                        null);
        assertEquals(
                "ERR FQL1 query shape is not supported [unsupported_query_shape]"
                        + " — Missing partition_key predicate. Hint: Add partition_key = @partition.",
                detailAndHint.getMessage());

        FlowQueryException hintOnly =
                new FlowQueryException(
                        "unsupported_field",
                        "ERR FQL1 field is not supported",
                        "   ",
                        "Use next_run_at_ms instead of run_at_ms.",
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
        assertNull(hintOnly.detail());
        assertEquals(
                "ERR FQL1 field is not supported [unsupported_field]"
                        + " — Hint: Use next_run_at_ms instead of run_at_ms.",
                hintOnly.getMessage());

        FlowQueryException positionOnly =
                new FlowQueryException(
                        "invalid_syntax",
                        "ERR FQL1 invalid syntax",
                        null,
                        null,
                        new FlowQueryErrorPosition(1, 1, 1),
                        null,
                        null,
                        null,
                        null,
                        null,
                        null);
        assertEquals(
                "ERR FQL1 invalid syntax [invalid_syntax] at line 1, column 1, byte 1",
                positionOnly.getMessage());

        FlowQueryException blankHeadline =
                new FlowQueryException(
                        "", "", null, null, null, null, null, null, null, null, null);
        assertEquals("error", blankHeadline.code());
        assertEquals("", blankHeadline.serverMessage());
        assertEquals("Flow query failed [error]", blankHeadline.getMessage());
    }

    @Test
    void distinguishesQueryConcurrencyLimitFromGenericServerOverloadAndNonQueryErrors() {
        NativeServerException concurrencyNative =
                new NativeServerException(
                        NativeProtocol.STATUS_BUSY,
                        Map.of(
                                "code",
                                "query_concurrency_exceeded",
                                "message",
                                "ERR Flow query concurrency limit exceeded",
                                "retryable",
                                true,
                                "safe_to_retry",
                                true,
                                "retry_after_ms",
                                100L));
        FerricStoreException overloadedConcurrency = FerricStoreErrors.map(concurrencyNative);
        assertInstanceOf(OverloadedException.class, overloadedConcurrency);

        FerricStoreClient concurrencyClient =
                FerricStoreClient.fromExecutor(failingExecutor(overloadedConcurrency));
        FlowQueryException concurrencyError =
                assertThrows(
                        FlowQueryException.class,
                        () -> concurrencyClient.list("order", "queued", "tenant-a", 10));
        assertEquals("query_concurrency_exceeded", concurrencyError.code());
        assertEquals(Boolean.TRUE, concurrencyError.retryable());
        assertEquals(Boolean.TRUE, concurrencyError.safeToRetry());
        assertEquals(100L, concurrencyError.retryAfterMs());
        assertSame(concurrencyNative, concurrencyError.getCause());

        NativeServerException genericBusyNative =
                new NativeServerException(
                        NativeProtocol.STATUS_BUSY,
                        Map.of("code", "busy", "message", "BUSY shard overloaded"));
        FerricStoreException genericOverload = FerricStoreErrors.map(genericBusyNative);
        FerricStoreClient busyClient =
                FerricStoreClient.fromExecutor(failingExecutor(genericOverload));
        OverloadedException keptOverload =
                assertThrows(
                        OverloadedException.class,
                        () -> busyClient.flowQuery("FROM runs RETURN COUNT", null));
        assertSame(genericOverload, keptOverload);

        NativeServerException authNative =
                new NativeServerException(
                        NativeProtocol.STATUS_AUTH,
                        Map.of("code", "auth", "message", "NOAUTH Authentication required"));
        FerricStoreClient authClient = FerricStoreClient.fromExecutor(failingExecutor(authNative));
        NativeServerException keptAuth =
                assertThrows(
                        NativeServerException.class,
                        () -> authClient.flowQuery("FROM runs RETURN COUNT", null));
        assertSame(authNative, keptAuth);

        NativeServerException unknownCmdNative =
                new NativeServerException(
                        NativeProtocol.STATUS_ERROR,
                        Map.of(
                                "code",
                                "error",
                                "message",
                                "ERR unknown command 'FLOW.QUERY.INDEXES'"));
        FerricStoreClient unknownClient =
                FerricStoreClient.fromExecutor(failingExecutor(unknownCmdNative));
        NativeServerException keptUnknown =
                assertThrows(
                        NativeServerException.class,
                        () -> unknownClient.flowInsights().queryIndexes());
        assertSame(unknownCmdNative, keptUnknown);
    }

    @Test
    void toleratesMalformedPositionAndLegacyPlainFqlErrors() {
        Map<String, Object> badPositionPayload = new LinkedHashMap<>();
        badPositionPayload.put("code", "invalid_syntax");
        badPositionPayload.put("message", "ERR FQL1 invalid syntax");
        badPositionPayload.put("position", Map.of("byte", -1, "line", 1, "column", "bad"));
        NativeServerException badPosNative =
                new NativeServerException(NativeProtocol.STATUS_BAD_REQUEST, badPositionPayload);

        FerricStoreClient badPosClient =
                FerricStoreClient.fromExecutor(failingExecutor(badPosNative));
        FlowQueryException decoded =
                assertThrows(
                        FlowQueryException.class, () -> badPosClient.flowQuery("FROM runs", null));
        assertNull(decoded.position());
        assertEquals("invalid_syntax", decoded.code());

        NativeServerException legacyFql =
                new NativeServerException(
                        NativeProtocol.STATUS_ERROR,
                        "ERR FQL1 invalid syntax".getBytes(StandardCharsets.UTF_8));
        FerricStoreClient legacyClient = FerricStoreClient.fromExecutor(failingExecutor(legacyFql));
        FlowQueryException decodedLegacy =
                assertThrows(
                        FlowQueryException.class, () -> legacyClient.flowQuery("FROM runs", null));
        assertEquals("error", decodedLegacy.code());
        assertEquals("ERR FQL1 invalid syntax", decodedLegacy.serverMessage());
        assertEquals(Map.of(), decodedLegacy.raw());
    }

    @Test
    void treatsNullParamsAsEmptyAndValidatesQueryAndParamEntries() {
        List<Map<String, Object>> seenParams = new ArrayList<>();
        List<String> seenQueries = new ArrayList<>();
        CommandExecutor recordingExecutor = new RecordingExecutor(seenQueries, seenParams);
        FerricStoreClient client = FerricStoreClient.fromExecutor(recordingExecutor);

        Map<String, Object> syncNullParams =
                client.flowQuery("FROM runs WHERE partition_key = @p RETURN COUNT", null);
        assertEquals(0L, syncNullParams.get("count"));
        assertEquals(Map.of(), seenParams.get(0));

        Map<String, Object> asyncNullParams =
                client.flowQueryAsync(
                                "EXPLAIN FROM runs WHERE partition_key = @p RETURN COUNT", null)
                        .join();
        assertEquals(0L, asyncNullParams.get("count"));
        assertEquals("EXPLAIN FROM runs WHERE partition_key = @p RETURN COUNT", seenQueries.get(1));
        assertEquals(Map.of(), seenParams.get(1));

        assertThrows(IllegalArgumentException.class, () -> client.flowQuery(null, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> client.flowQuery("   ", Map.of()));
        assertThrows(IllegalArgumentException.class, () -> client.flowQueryAsync("   ", Map.of()));

        String oversized = "A".repeat(16 * 1024 + 1);
        IllegalArgumentException tooLarge =
                assertThrows(
                        IllegalArgumentException.class, () -> client.flowQuery(oversized, null));
        assertTrue(tooLarge.getMessage().contains("16384"));
        assertThrows(IllegalArgumentException.class, () -> client.flowQueryAsync(oversized, null));

        Map<String, Object> nullKey = Collections.singletonMap(null, "v");
        IllegalArgumentException nullKeyError =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> client.flowQuery("FROM runs RETURN COUNT", nullKey));
        assertTrue(nullKeyError.getMessage().contains("names must not be blank"));

        Map<String, Object> blankKey = Map.of("  ", "v");
        assertThrows(
                IllegalArgumentException.class,
                () -> client.flowQuery("FROM runs RETURN COUNT", blankKey));

        Map<String, Object> nullValue = Collections.singletonMap("partition", null);
        IllegalArgumentException nullValueError =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> client.flowQuery("FROM runs RETURN COUNT", nullValue));
        assertTrue(nullValueError.getMessage().contains("partition"));
        assertTrue(nullValueError.getMessage().contains("must not be null"));
    }

    @Test
    void handlesDirectHttpErrorMapAndAlreadyDecodedFlowQueryException() {
        HttpCommandException directHttp =
                new HttpCommandException(
                        "ERR FQL1 syntax error",
                        "invalid_syntax",
                        false,
                        false,
                        0L,
                        Map.of(
                                "code",
                                "invalid_syntax",
                                "message",
                                "ERR FQL1 syntax error",
                                "detail",
                                "Unexpected token.",
                                "hint",
                                "Check WHERE clause."));
        FerricStoreException classified = FerricStoreErrors.map(directHttp);
        assertInstanceOf(InvalidCommandException.class, classified);

        FerricStoreClient client = FerricStoreClient.fromExecutor(failingExecutor(classified));
        FlowQueryException decoded =
                assertThrows(
                        FlowQueryException.class,
                        () -> client.flowQuery("FROM runs WHERE", Map.of()));
        assertEquals("invalid_syntax", decoded.code());
        assertEquals("Unexpected token.", decoded.detail());
        assertEquals("Check WHERE clause.", decoded.hint());
        assertSame(directHttp, decoded.getCause());

        FerricStoreClient passthroughClient =
                FerricStoreClient.fromExecutor(failingExecutor(decoded));
        assertSame(
                decoded,
                assertThrows(
                        FlowQueryException.class,
                        () -> passthroughClient.flowQuery("FROM runs", null)));
    }

    @Test
    void flowQueryErrorPositionCountsFromOne() {
        assertThrows(IllegalArgumentException.class, () -> new FlowQueryErrorPosition(0, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new FlowQueryErrorPosition(1, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new FlowQueryErrorPosition(1, 1, 0));
    }

    private static CommandExecutor failingExecutor(RuntimeException failure) {
        return new FailingExecutor(failure);
    }

    private record RecordingExecutor(List<String> queries, List<Map<String, Object>> params)
            implements CommandExecutor {
        @Override
        public Object execute(List<Object> args) {
            throw new AssertionError("expected flowQuery");
        }

        @Override
        public Object flowQuery(String query, Map<String, ?> values) {
            queries.add(query);
            params.add(new LinkedHashMap<>(values));
            return Map.of("version", "ferric.flow.query.result/v1", "count", 0L);
        }

        @Override
        public CompletableFuture<Object> flowQueryAsync(String query, Map<String, ?> values) {
            return CompletableFuture.completedFuture(flowQuery(query, values));
        }
    }

    private record FailingExecutor(RuntimeException failure) implements CommandExecutor {
        @Override
        public Object execute(List<Object> args) {
            throw failure;
        }

        @Override
        public Object flowQuery(String query, Map<String, ?> params) {
            throw failure;
        }

        @Override
        public CompletableFuture<Object> flowQueryAsync(String query, Map<String, ?> params) {
            return AsyncFutures.failed(failure);
        }
    }

    private record NativeReply(int status, Object body) {}

    private static Future<Void> serveNativeResponses(
            ServerSocket server, ExecutorService tasks, List<NativeReply> replies) {
        return tasks.submit(
                () -> {
                    try (Socket socket = server.accept()) {
                        NativeFrame hello = readRequest(socket);
                        Map<String, Object> codecs = new LinkedHashMap<>();
                        codecs.put("flow_query_result_v1", List.of(0x0100L));
                        codecs.put("kv_mget_v1", List.of(0x0104L, 0x020CL));
                        codecs.put("ok_list_v1", List.of(0x0102L, 0x0105L, 0x020FL, 0x0210L));
                        codecs.put("pipeline_v1", List.of((long) NativeProtocol.OP_PIPELINE));
                        writeResponse(
                                socket,
                                hello.identity(),
                                NativeProtocol.STATUS_OK,
                                Map.of(
                                        "protocol",
                                        "ferricstore-native",
                                        "version",
                                        1L,
                                        "auth_required",
                                        false,
                                        "capabilities",
                                        Map.of(
                                                "limits",
                                                Map.of("max_response_bytes", 65_536L),
                                                "response_codecs",
                                                Map.of("compact_response_opcodes", codecs))));
                        for (NativeReply reply : replies) {
                            NativeFrame request = readRequest(socket);
                            writeResponse(socket, request.identity(), reply.status(), reply.body());
                        }
                    }
                    return null;
                });
    }

    private static NativeFrame readRequest(Socket socket) throws IOException {
        byte[] header = socket.getInputStream().readNBytes(NativeProtocol.HEADER_BYTES);
        assertEquals(NativeProtocol.HEADER_BYTES, header.length);
        ByteBuffer input = ByteBuffer.wrap(header).order(ByteOrder.BIG_ENDIAN);
        byte[] magic = new byte[NativeProtocol.MAGIC.length];
        input.get(magic);
        int version = Byte.toUnsignedInt(input.get());
        assertEquals(NativeProtocol.REQUEST_VERSION, version);
        int flags = Byte.toUnsignedInt(input.get());
        long laneId = Integer.toUnsignedLong(input.getInt());
        int opcode = Short.toUnsignedInt(input.getShort());
        long requestId = input.getLong();
        int length = input.getInt();
        byte[] body = socket.getInputStream().readNBytes(length);
        assertEquals(length, body.length);
        return new NativeFrame(new NativeFrame.Identity(laneId, opcode, requestId), flags, body);
    }

    private static void writeResponse(
            Socket socket, NativeFrame.Identity identity, int status, Object value)
            throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(payload)) {
            output.writeShort(status);
            output.write(NativeValueCodec.encode(value, 64 * 1024));
        }
        byte[] body = payload.toByteArray();
        ByteBuffer header =
                ByteBuffer.allocate(NativeProtocol.HEADER_BYTES).order(ByteOrder.BIG_ENDIAN);
        header.put(NativeProtocol.MAGIC);
        header.put((byte) NativeProtocol.RESPONSE_VERSION);
        header.put((byte) 0);
        header.putInt((int) identity.laneId());
        header.putShort((short) identity.opcode());
        header.putLong(identity.requestId());
        header.putInt(body.length);
        socket.getOutputStream().write(header.array());
        socket.getOutputStream().write(body);
        socket.getOutputStream().flush();
    }
}
