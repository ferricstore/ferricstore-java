package com.ferricstore;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Function;

/** Shared native-protocol mock server helpers for capability and wire contract tests. */
final class MockNativeServerSupport {
    private MockNativeServerSupport() {}

    static Map<String, Object> helloMap(
            boolean claimPreference,
            boolean claimStatePreference,
            boolean workerHeartbeat,
            boolean flowArchive) {
        Map<String, Object> compactOpcodes = new LinkedHashMap<>();
        compactOpcodes.put("flow_complete_and_claim_v1", List.of(0x025CL));
        compactOpcodes.put("flow_push_batch_v1", List.of(0x0260L));
        Map<String, Object> capabilities = new LinkedHashMap<>();
        capabilities.put("limits", Map.of("max_response_bytes", 1_048_576L));
        capabilities.put("response_codecs", Map.of("compact_response_opcodes", compactOpcodes));
        capabilities.put("claim_preference", claimPreference);
        capabilities.put("claim_state_preference", claimStatePreference);
        capabilities.put("worker_heartbeat", workerHeartbeat);
        capabilities.put("flow_archive", flowArchive);
        return Map.of(
                "protocol",
                "ferricstore-native",
                "version",
                1L,
                "auth_required",
                false,
                "capabilities",
                capabilities);
    }

    static List<NativeFrame> runSession(
            Map<String, Object> hello,
            Function<NativeFrame, Object> responder,
            Consumer<FerricStoreClient> clientAction)
            throws IOException, InterruptedException, ExecutionException, TimeoutException {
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
                                    List<NativeFrame> requests = new ArrayList<>();
                                    try {
                                        while (true) {
                                            NativeFrame req = readRequest(socket);
                                            requests.add(req);
                                            if ((req.flags() & NativeProtocol.FLAG_NO_REPLY) != 0) {
                                                continue;
                                            }
                                            Object reply = responder.apply(req);
                                            writeResponse(
                                                    socket,
                                                    req.identity(),
                                                    0,
                                                    NativeProtocol.STATUS_OK,
                                                    reply);
                                        }
                                    } catch (EOFException closed) {
                                        return requests;
                                    }
                                }
                            });
            try (FerricStoreClient client =
                    FerricStoreClient.connect(
                            "ferric://127.0.0.1:" + server.getLocalPort(), new JsonCodec())) {
                clientAction.accept(client);
            }
            return served.get(10, TimeUnit.SECONDS);
        } finally {
            tasks.shutdownNow();
        }
    }

    static NativeFrame readRequest(Socket socket) throws IOException {
        byte[] header = readExact(socket.getInputStream(), NativeProtocol.HEADER_BYTES);
        int flags = Byte.toUnsignedInt(header[5]);
        long laneId = Integer.toUnsignedLong(readInt(header, 6));
        int opcode = ((header[10] & 0xFF) << 8) | (header[11] & 0xFF);
        long requestId = readLong(header, 12);
        int bodyLen = readInt(header, 20);
        byte[] body = readExact(socket.getInputStream(), bodyLen);
        return new NativeFrame(new NativeFrame.Identity(laneId, opcode, requestId), flags, body);
    }

    static void writeResponse(
            Socket socket, NativeFrame.Identity id, int flags, int status, Object value)
            throws IOException {
        byte[] encoded = NativeValueCodec.encode(value, NativeProtocol.DEFAULT_MAX_RESPONSE_BYTES);
        byte[] body = new byte[2 + encoded.length];
        body[0] = (byte) (status >>> 8);
        body[1] = (byte) status;
        System.arraycopy(encoded, 0, body, 2, encoded.length);
        writeRawResponse(socket, id, flags, body);
    }

    static void writeRawResponse(Socket socket, NativeFrame.Identity id, int flags, byte[] body)
            throws IOException {
        ByteArrayOutputStream frame =
                new ByteArrayOutputStream(NativeProtocol.HEADER_BYTES + body.length);
        try (DataOutputStream out = new DataOutputStream(frame)) {
            out.write(NativeProtocol.MAGIC);
            out.writeByte(NativeProtocol.RESPONSE_VERSION);
            out.writeByte(flags);
            out.writeInt((int) id.laneId());
            out.writeShort(id.opcode());
            out.writeLong(id.requestId());
            out.writeInt(body.length);
            out.write(body);
        }
        socket.getOutputStream().write(frame.toByteArray());
        socket.getOutputStream().flush();
    }

    static void writePushJobsBatch(Socket socket, long subscriptionId, List<ClaimedItem> jobs)
            throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(payload)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_PUSH_BATCH);
            out.writeLong(subscriptionId);
            out.writeByte(0); // PUSH_KIND_JOBS
            out.writeInt(jobs.size());
            for (ClaimedItem job : jobs) {
                writeBin(out, job.id());
                writeBin(out, job.partitionKey() == null ? "" : job.partitionKey());
                writeBin(out, job.leaseToken());
                out.writeLong(job.fencingToken());
            }
        }
        writeRawResponse(
                socket,
                new NativeFrame.Identity(0L, NativeProtocol.OP_FLOW_PUSH_BATCH, 0L),
                NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                payload.toByteArray());
    }

    static void writePushTerminated(Socket socket, long subscriptionId, int status, String message)
            throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(payload)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_PUSH_BATCH);
            out.writeLong(subscriptionId);
            out.writeByte(1); // PUSH_KIND_TERMINATED
            out.writeShort(status);
            writeBin(out, message);
        }
        writeRawResponse(
                socket,
                new NativeFrame.Identity(0L, NativeProtocol.OP_FLOW_PUSH_BATCH, 0L),
                NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                payload.toByteArray());
    }

    static int readInt(byte[] data, int offset) {
        return ((data[offset] & 0xFF) << 24)
                | ((data[offset + 1] & 0xFF) << 16)
                | ((data[offset + 2] & 0xFF) << 8)
                | (data[offset + 3] & 0xFF);
    }

    static long readLong(byte[] data, int offset) {
        long value = 0;
        for (int i = 0; i < 8; i++) {
            value = (value << 8) | (data[offset + i] & 0xFFL);
        }
        return value;
    }

    private static void writeBin(DataOutputStream out, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] readExact(InputStream in, int length) throws IOException {
        byte[] data = new byte[length];
        int offset = 0;
        while (offset < length) {
            int read = in.read(data, offset, length - offset);
            if (read < 0) {
                throw new EOFException("unexpected EOF");
            }
            offset += read;
        }
        return data;
    }
}
