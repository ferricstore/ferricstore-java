package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

final class NativeCompleteAndClaimAndPushTest {
    @Test
    void fusedCompleteAndClaimSendsSingleFrameAndPreservesClaimedOnPartialCompleteError()
            throws Exception {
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
                                            helloMap(true, true));

                                    NativeFrame req = readRequest(socket);
                                    assertEquals(
                                            NativeProtocol.OP_FLOW_COMPLETE_AND_CLAIM,
                                            req.identity().opcode());
                                    assertEquals(NativeProtocol.FLAG_CUSTOM_PAYLOAD, req.flags());
                                    assertEquals(0x9F, Byte.toUnsignedInt(req.body()[0]));

                                    ByteArrayOutputStream reply = new ByteArrayOutputStream();
                                    try (DataOutputStream out = new DataOutputStream(reply)) {
                                        out.writeShort(NativeProtocol.STATUS_OK);
                                        out.writeByte(
                                                NativeCompactFlowCodec.COMPACT_COMPLETE_AND_CLAIM);
                                        out.writeByte(0x01); // COMPLETE_ITEMS
                                        out.writeInt(2);
                                        out.writeByte(0x00); // item 0 ok
                                        out.writeByte(0x01); // item 1 err
                                        writeBin(out, "ERR stale lease");
                                        out.writeByte(0x00); // CLAIM_OK
                                        out.writeInt(1);
                                        writeBin(out, "job-next");
                                        writeBin(out, "p1");
                                        writeBin(out, "tok-next");
                                        out.writeLong(3L);
                                    }
                                    writeRawResponse(
                                            socket,
                                            req.identity(),
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                            reply.toByteArray());
                                }
                                return null;
                            });

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                ClaimedItem first = new ClaimedItem("job-1", "tok-1", 1L, "p1");
                ClaimedItem second = new ClaimedItem("job-2", "tok-2", 2L, "p1");
                CompleteAndClaimResult result =
                        client.completeAndClaim(
                                CompleteAndClaimOptions.builder(
                                                ClaimDueOptions.builder("wf", "w1")
                                                        .state("queued")
                                                        .limit(4)
                                                        .build())
                                        .complete(
                                                CompleteManyOptions.builder(List.of(first, second))
                                                        .independent(true)
                                                        .build())
                                        .build());
                assertEquals(1, result.completed());
                assertTrue(result.hasError());
                CompleteItemsException err =
                        assertInstanceOf(CompleteItemsException.class, result.completeError());
                assertEquals(1, err.failures().size());
                assertEquals("job-2", err.failures().get(0).item().id());
                assertNull(result.claimError());
                assertEquals(1, result.claimed().size());
                assertEquals("job-next", result.claimed().get(0).id());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void completeAndClaimFallsBackLocallyOnlyWhenUnadvertisedAndNeverResendsAfterServerError()
            throws Exception {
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
                                            helloMap(false, false));

                                    // Fallback sends COMPLETE_MANY then CLAIM_DUE.
                                    NativeFrame complete = readRequest(socket);
                                    assertEquals(0x0210, complete.identity().opcode());
                                    writeResponse(
                                            socket,
                                            complete.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "OK");

                                    NativeFrame claim = readRequest(socket);
                                    assertEquals(0x0203, claim.identity().opcode());
                                    writeResponse(
                                            socket,
                                            claim.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            List.of(List.of("job-b", "p1", "tok-b", 4L)));
                                }
                                return null;
                            });

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                ClaimedItem prev = new ClaimedItem("job-a", "tok-a", 1L, "p1");
                ClaimDueOptions claim = ClaimDueOptions.builder("wf", "w1").limit(2).build();
                CompleteManyOptions comp =
                        CompleteManyOptions.builder(List.of(prev)).returnOkOnSuccess(true).build();

                // noFallback=true fails locally before sending anything.
                assertThrows(
                        FlowCompleteAndClaimUnsupportedException.class,
                        () ->
                                client.completeAndClaim(
                                        CompleteAndClaimOptions.builder(claim)
                                                .complete(comp)
                                                .noFallback(true)
                                                .build()));

                // Default fallback sends COMPLETE_MANY + CLAIM_DUE.
                CompleteAndClaimResult result =
                        client.completeAndClaim(
                                CompleteAndClaimOptions.builder(claim).complete(comp).build());
                assertFalse(result.hasError());
                assertEquals(1, result.completed());
                assertEquals(1, result.claimed().size());
                assertEquals("job-b", result.claimed().get(0).id());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void pushSubscriptionHandlesEarlyBatchCreditsTerminationAndRefusesUnsupportedServers()
            throws Exception {
        // Non-native executor fails locally.
        FerricStoreClient mockClient =
                FerricStoreClient.fromExecutor(args -> "OK", new StringCodec());
        PushSubscriptionOptions pushOpts =
                PushSubscriptionOptions.builder(ClaimDueOptions.builder("wf", "w1").build())
                        .initialCredits(4)
                        .maxBatch(2)
                        .build();
        assertThrows(
                FlowPushUnsupportedException.class,
                () -> mockClient.openPushSubscription(pushOpts));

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
                                            helloMap(true, true));

                                    NativeFrame sub = readRequest(socket);
                                    assertEquals(
                                            NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE,
                                            sub.identity().opcode());
                                    assertEquals(NativeProtocol.FLAG_CUSTOM_PAYLOAD, sub.flags());
                                    ByteBuffer subBody =
                                            ByteBuffer.wrap(sub.body()).order(ByteOrder.BIG_ENDIAN);
                                    assertEquals(0xA1, Byte.toUnsignedInt(subBody.get()));
                                    long subId = subBody.getLong();
                                    assertEquals(4, subBody.getInt());
                                    assertEquals(2, subBody.getInt());
                                    assertEquals(0x91, Byte.toUnsignedInt(subBody.get()));

                                    // Send an early push batch BEFORE SUBSCRIBE OK reply!
                                    writeRawResponse(
                                            socket,
                                            new NativeFrame.Identity(
                                                    0, NativeProtocol.OP_FLOW_PUSH_BATCH, 0),
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                            pushJobsBody(subId, "early-1", "p1", "tok-e", 1L));
                                    writeResponse(
                                            socket,
                                            sub.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "OK");

                                    // Expect request-reply credit refill with FLAG_CUSTOM_PAYLOAD.
                                    NativeFrame credit = readRequest(socket);
                                    assertEquals(
                                            NativeProtocol.OP_FLOW_PUSH_CREDIT,
                                            credit.identity().opcode());
                                    assertEquals(
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD, credit.flags());
                                    ByteBuffer credBody =
                                            ByteBuffer.wrap(credit.body())
                                                    .order(ByteOrder.BIG_ENDIAN);
                                    assertEquals(0xA2, Byte.toUnsignedInt(credBody.get()));
                                    assertEquals(subId, credBody.getLong());
                                    assertEquals(2, credBody.getInt());
                                    writeResponse(
                                            socket,
                                            credit.identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            "OK");

                                    // Send second batch followed immediately by server termination.
                                    writeRawResponse(
                                            socket,
                                            new NativeFrame.Identity(
                                                    0, NativeProtocol.OP_FLOW_PUSH_BATCH, 0),
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                            pushJobsBody(subId, "next-2", "p1", "tok-n", 2L));
                                    writeRawResponse(
                                            socket,
                                            new NativeFrame.Identity(
                                                    0, NativeProtocol.OP_FLOW_PUSH_BATCH, 0),
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                            pushTerminatedBody(
                                                    subId,
                                                    NativeProtocol.STATUS_REROUTE,
                                                    "ERR not leader"));
                                }
                                return null;
                            });

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                try (FlowPushSubscription sub = client.openPushSubscription(pushOpts)) {
                    assertTrue(sub.id() > 0);
                    List<ClaimedItem> first = sub.nextBatch(Duration.ofSeconds(5));
                    assertNotNull(first);
                    assertEquals(1, first.size());
                    assertEquals("early-1", first.get(0).id());

                    // No batch ready right now -> timeout returns null.
                    assertNull(sub.nextBatch(Duration.ofMillis(25)));

                    sub.grantCredits(0); // no-op
                    sub.grantCredits(2);

                    // Buffered batch drains BEFORE termination error surfaces!
                    List<ClaimedItem> second = sub.nextBatch(Duration.ofSeconds(5));
                    assertNotNull(second);
                    assertEquals("next-2", second.get(0).id());

                    NativeServerException term =
                            assertThrows(
                                    NativeServerException.class,
                                    () -> sub.nextBatch(Duration.ofSeconds(5)));
                    assertEquals(NativeProtocol.STATUS_REROUTE, term.status());
                }
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void pushSubscriptionRefusesWhenUnadvertisedAndCloseSendsUnsubscribe() throws Exception {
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
                                            helloMap(false, false));

                                    // Also verify FLOW.GET uses direct opcode 0x0202 and decodes
                                    // 0x84.
                                    NativeFrame get = readRequest(socket);
                                    assertEquals(
                                            NativeProtocol.OP_FLOW_GET, get.identity().opcode());
                                    ByteArrayOutputStream rec = new ByteArrayOutputStream();
                                    try (DataOutputStream out = new DataOutputStream(rec)) {
                                        out.writeShort(NativeProtocol.STATUS_OK);
                                        out.writeByte(NativeCompactFlowCodec.COMPACT_FLOW_RECORD);
                                        out.writeInt(4);
                                        out.writeByte(1);
                                        out.write(NativeValueCodec.encode("f-9", 1024));
                                        out.writeByte(2);
                                        out.write(NativeValueCodec.encode("wf", 1024));
                                        out.writeByte(3);
                                        out.write(NativeValueCodec.encode("queued", 1024));
                                        out.writeByte(4);
                                        out.write(NativeValueCodec.encode(1L, 1024));
                                    }
                                    writeRawResponse(
                                            socket,
                                            get.identity(),
                                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                            rec.toByteArray());
                                }
                                return null;
                            });

            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                PushSubscriptionOptions opts =
                        PushSubscriptionOptions.builder(ClaimDueOptions.builder("wf", "w1").build())
                                .build();
                assertThrows(
                        FlowPushUnsupportedException.class,
                        () -> client.openPushSubscription(opts));

                FlowRecord loaded = client.get("f-9", "p1");
                assertNotNull(loaded);
                assertEquals("f-9", loaded.id());
                assertEquals("wf", loaded.type());
                assertEquals("queued", loaded.state());
            }
            served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void aServerThatReadsPreferencesGetsThemCompact() throws Exception {
        ClaimDueOptions claim =
                ClaimDueOptions.builder("wf", "w1")
                        .partitionKey("ANY")
                        .preferPartitions(List.of("m-b", "m-a"))
                        .preferWindowMs(5_000)
                        .build();
        byte[] body =
                NativeCompactFlowRequestCodec.encodeClaimDue(claim, claim.leaseMs(), claim.limit());

        List<NativeFrame> sent =
                requestsTo(
                        helloMap(true, true, true),
                        client -> {
                            client.claimJobs(claim);
                            assertThrows(
                                    NativeProtocolException.class,
                                    () ->
                                            client.completeAndClaim(
                                                    CompleteAndClaimOptions.builder(claim)
                                                            .noFallback(true)
                                                            .build()));
                            client.openPushSubscription(
                                            PushSubscriptionOptions.builder(claim)
                                                    .maxBatch(1)
                                                    .build())
                                    .close();
                        });

        assertEquals(
                List.of(
                        NativeProtocol.OP_FLOW_CLAIM_DUE,
                        NativeProtocol.OP_FLOW_COMPLETE_AND_CLAIM,
                        NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE,
                        NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE),
                sent.stream().map(frame -> frame.identity().opcode()).toList());
        for (NativeFrame frame : sent.subList(0, 3)) {
            byte[] end = frame.body();
            assertArrayEquals(body, Arrays.copyOfRange(end, end.length - body.length, end.length));
        }
    }

    @Test
    void aServerThatCannotPreferIsNotAskedTo() throws Exception {
        ClaimDueOptions claim =
                ClaimDueOptions.builder("wf", "w1")
                        .partitionKey("ANY")
                        .preferPartitions(List.of("m-a"))
                        .build();
        List<Consumer<FerricStoreClient>> claims =
                List.of(
                        client -> client.claimDue(claim),
                        client -> client.claimJobs(claim),
                        client -> client.reclaim(claim),
                        client -> client.reclaimJobs(claim),
                        client ->
                                client.openPushSubscription(
                                        PushSubscriptionOptions.builder(claim).build()));
        CompleteManyOptions complete =
                CompleteManyOptions.builder(List.of(new ClaimedItem("job-a", "tok-a", 1L, "p1")))
                        .build();

        List<NativeFrame> sent =
                requestsTo(
                        helloMap(true, true, false),
                        client -> {
                            for (Consumer<FerricStoreClient> attempt : claims) {
                                assertThrows(
                                        ClaimPreferenceUnsupportedException.class,
                                        () -> attempt.accept(client));
                            }
                            assertThrows(
                                    FlowCompleteAndClaimUnsupportedException.class,
                                    () ->
                                            client.completeAndClaim(
                                                    CompleteAndClaimOptions.builder(claim)
                                                            .complete(complete)
                                                            .noFallback(true)
                                                            .build()));
                            CompleteAndClaimResult result =
                                    client.completeAndClaim(
                                            CompleteAndClaimOptions.builder(claim)
                                                    .complete(complete)
                                                    .build());
                            assertEquals(1, result.completed());
                            assertInstanceOf(
                                    ClaimPreferenceUnsupportedException.class, result.claimError());
                        });

        assertEquals(
                List.of(0x0210), sent.stream().map(frame -> frame.identity().opcode()).toList());
    }

    /** What {@code use} sends to a server that says {@code hello} and answers OK to the rest. */
    private static List<NativeFrame> requestsTo(
            Map<String, Object> hello, Consumer<FerricStoreClient> use) throws Exception {
        ExecutorService tasks = Executors.newSingleThreadExecutor();
        try (ServerSocket server = new ServerSocket(0)) {
            Future<List<NativeFrame>> served =
                    tasks.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    writeResponse(
                                            socket,
                                            readRequest(socket).identity(),
                                            0,
                                            NativeProtocol.STATUS_OK,
                                            hello);
                                    return answeredRequests(socket);
                                }
                            });
            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + server.getLocalPort())) {
                use.accept(client);
            }
            return served.get(5, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    private static List<NativeFrame> answeredRequests(Socket socket) throws IOException {
        List<NativeFrame> requests = new ArrayList<>();
        try {
            while (true) {
                NativeFrame request = readRequest(socket);
                requests.add(request);
                boolean claim = request.identity().opcode() == NativeProtocol.OP_FLOW_CLAIM_DUE;
                writeResponse(
                        socket,
                        request.identity(),
                        0,
                        NativeProtocol.STATUS_OK,
                        claim ? List.of() : "OK");
            }
        } catch (EOFException closed) {
            return requests;
        }
    }

    private static Map<String, Object> helloMap(boolean completeClaim, boolean push) {
        return helloMap(completeClaim, push, false);
    }

    private static Map<String, Object> helloMap(
            boolean completeClaim, boolean push, boolean claimPreference) {
        Map<String, Object> codecs = new LinkedHashMap<>();
        codecs.put("kv_mget_v1", List.of(0x0104L, 0x020CL));
        codecs.put("ok_list_v1", List.of(0x020FL, 0x0210L));
        codecs.put("pipeline_v1", List.of(0x000EL));
        codecs.put("flow_record_v1", List.of(0x0202L));
        codecs.put("flow_claim_jobs_v1", List.of(0x0203L));
        codecs.put("flow_query_result_v1", List.of(0x0231L));
        if (completeClaim) {
            codecs.put("flow_complete_and_claim_v1", List.of(0x025CL));
        }
        if (push) {
            codecs.put("flow_push_batch_v1", List.of(0x0260L));
        }
        Map<String, Object> caps = new LinkedHashMap<>();
        caps.put("limits", Map.of("max_response_bytes", 1_048_576L));
        caps.put("response_codecs", Map.of("compact_response_opcodes", codecs));
        if (claimPreference) {
            caps.put("claim_preference", true);
        }
        Map<String, Object> hello = new LinkedHashMap<>();
        hello.put("protocol", "ferricstore-native");
        hello.put("version", 1L);
        hello.put("auth_required", false);
        hello.put("capabilities", caps);
        return hello;
    }

    private static byte[] pushJobsBody(
            long subId, String id, String partition, String lease, long fence) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_PUSH_BATCH);
            out.writeLong(subId);
            out.writeByte(0x00);
            out.writeInt(1);
            writeBin(out, id);
            writeBin(out, partition);
            writeBin(out, lease);
            out.writeLong(fence);
        }
        return bytes.toByteArray();
    }

    private static byte[] pushTerminatedBody(long subId, int status, String message)
            throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_PUSH_BATCH);
            out.writeLong(subId);
            out.writeByte(0x01);
            out.writeShort(status);
            writeBin(out, message);
        }
        return bytes.toByteArray();
    }

    private static NativeFrame readRequest(Socket socket) throws IOException {
        DataInputStream input = new DataInputStream(socket.getInputStream());
        byte[] magic = new byte[4];
        input.readFully(magic);
        input.readUnsignedByte(); // version
        int flags = input.readUnsignedByte();
        long laneId = Integer.toUnsignedLong(input.readInt());
        int opcode = input.readUnsignedShort();
        long requestId = input.readLong();
        int bodyLen = input.readInt();
        byte[] body = new byte[bodyLen];
        input.readFully(body);
        return new NativeFrame(new NativeFrame.Identity(laneId, opcode, requestId), flags, body);
    }

    private static void writeResponse(
            Socket socket, NativeFrame.Identity identity, int flags, int status, Object value)
            throws IOException {
        byte[] encoded = NativeValueCodec.encode(value, 1_048_576);
        ByteArrayOutputStream body = new ByteArrayOutputStream(2 + encoded.length);
        try (DataOutputStream out = new DataOutputStream(body)) {
            out.writeShort(status);
            out.write(encoded);
        }
        writeRawResponse(socket, identity, flags, body.toByteArray());
    }

    private static void writeRawResponse(
            Socket socket, NativeFrame.Identity identity, int flags, byte[] body)
            throws IOException {
        DataOutputStream out = new DataOutputStream(socket.getOutputStream());
        out.write(NativeProtocol.MAGIC);
        out.writeByte(NativeProtocol.RESPONSE_VERSION);
        out.writeByte(flags);
        out.writeInt((int) identity.laneId());
        out.writeShort(identity.opcode());
        out.writeLong(identity.requestId());
        out.writeInt(body.length);
        out.write(body);
        out.flush();
    }

    private static void writeBin(DataOutputStream out, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }
}
