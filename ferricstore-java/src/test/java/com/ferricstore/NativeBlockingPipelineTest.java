package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What the blocking {@code pipeline()} sends over native TCP. */
@Timeout(20)
final class NativeBlockingPipelineTest {
    private static final int BIG_FRAMES = 16 * 1024 * 1024;

    @Test
    void sendsTheCommandsAsOneRequestAndReturnsTheAnswersInOrder() throws Exception {
        try (RecordingServer server = new RecordingServer(BIG_FRAMES);
                NativeExecutor executor = NativeExecutor.connect(server.url())) {
            List<Object> answers =
                    executor.pipeline(
                            List.of(List.of("ECHO", "a"), List.of("ECHO", "b"), List.of("PING")));

            assertEquals(List.of("ECHO", "ECHO", "PING"), texts(answers));
            assertEquals(List.of("ECHO ECHO PING"), server.requests());
        }
    }

    @Test
    void sendsACommandThatWaitsOnTheServerAlone() throws Exception {
        try (RecordingServer server = new RecordingServer(BIG_FRAMES);
                NativeExecutor executor = NativeExecutor.connect(server.url())) {
            List<Object> answers =
                    executor.pipeline(
                            List.of(
                                    List.of("ECHO", "a"),
                                    List.of("PING"),
                                    List.of("BLPOP", "queue-a", 20),
                                    List.of("BLPOP", "queue-b", 20),
                                    List.of("ECHO", "b"),
                                    List.of("PING")));

            assertEquals(List.of("ECHO", "PING", "BLPOP", "BLPOP", "ECHO", "PING"), texts(answers));
            assertEquals(List.of("ECHO PING", "BLPOP", "BLPOP", "ECHO PING"), server.requests());
        }
    }

    @Test
    void runsTheCommandsAfterARefusedOneAndThrowsTheRefusal() throws Exception {
        try (RecordingServer server = new RecordingServer(BIG_FRAMES);
                NativeExecutor executor = NativeExecutor.connect(server.url())) {
            assertThrows(
                    StaleLeaseException.class,
                    () ->
                            executor.pipeline(
                                    List.of(
                                            List.of("ECHO", "a"),
                                            List.of("REFUSED"),
                                            List.of("PING"))));

            assertEquals(List.of("ECHO REFUSED PING"), server.requests());
        }
    }

    @Test
    void splitsABatchThatWouldNotFitTheServersFrameLimit() throws Exception {
        int maxFrameBytes = 64 * 1024;
        try (RecordingServer server = new RecordingServer(maxFrameBytes);
                NativeExecutor executor = NativeExecutor.connect(server.url())) {
            byte[] value = new byte[20 * 1024];
            List<List<Object>> commands =
                    IntStream.range(0, 10)
                            .<List<Object>>mapToObj(index -> List.of("ECHO", value))
                            .toList();

            assertEquals(Collections.nCopies(10, "ECHO"), texts(executor.pipeline(commands)));
            assertEquals(Collections.nCopies(10, "ECHO"), texts(await(executor, commands)));

            assertTrue(server.requests().size() < 20, "commands are still batched");
            assertTrue(
                    server.largestBody() <= maxFrameBytes,
                    "largest request was " + server.largestBody() + " bytes");
        }
    }

    @Test
    void sendsNothingWhenACommandIsInvalid() throws Exception {
        try (RecordingServer server = new RecordingServer(BIG_FRAMES);
                NativeExecutor executor = NativeExecutor.connect(server.url())) {
            assertThrows(
                    RuntimeException.class,
                    () -> executor.pipeline(List.of(List.of("PING"), List.of())));
            assertEquals(List.of(), executor.pipeline(List.of()));

            assertEquals(List.of(), server.requests());
        }
    }

    @Test
    void sendsOneCommandAtATimeInATransactionSession() throws Exception {
        try (RecordingServer server = new RecordingServer(BIG_FRAMES);
                NativeExecutor executor = NativeExecutor.connect(server.url());
                SessionCommandExecutor session = executor.openSession()) {
            session.pipeline(List.of(List.of("ECHO", "a"), List.of("PING")));

            assertEquals(List.of("ECHO", "PING"), server.requests());
        }
    }

    @Test
    void pipelineAsyncIsolatesBlockingCommandsAndHonorsDedicatedSessions() throws Exception {
        try (RecordingServer server = new RecordingServer(BIG_FRAMES);
                NativeExecutor executor = NativeExecutor.connect(server.url());
                SessionCommandExecutor session = executor.openSession()) {
            List<Object> answers =
                    executor.pipelineAsync(
                                    List.of(
                                            List.of("ECHO", "a"),
                                            List.of("PING"),
                                            List.of("BLPOP", "queue-a", 20),
                                            List.of(
                                                    "FLOW.RECLAIM",
                                                    "jobs",
                                                    "WORKER",
                                                    "w",
                                                    "BLOCK",
                                                    500),
                                            List.of("COMMAND_EXEC", "BLPOP", "queue-b", 20),
                                            List.of("ECHO", "b"),
                                            List.of("PING")))
                            .get(5, TimeUnit.SECONDS);

            assertEquals(
                    List.of(
                            "ECHO",
                            "PING",
                            "BLPOP",
                            "FLOW.RECLAIM",
                            "COMMAND_EXEC",
                            "ECHO",
                            "PING"),
                    texts(answers));
            assertEquals(
                    List.of("ECHO PING", "BLPOP", "FLOW.RECLAIM", "COMMAND_EXEC", "ECHO PING"),
                    server.requests());

            List<Object> sessionAnswers =
                    session.pipelineAsync(List.of(List.of("ECHO", "a"), List.of("PING")))
                            .get(5, TimeUnit.SECONDS);
            assertEquals(List.of("ECHO", "PING"), texts(sessionAnswers));
            assertEquals(
                    List.of(
                            "ECHO PING",
                            "BLPOP",
                            "FLOW.RECLAIM",
                            "COMMAND_EXEC",
                            "ECHO PING",
                            "ECHO",
                            "PING"),
                    server.requests());
        }
    }

    @Test
    void executeAndExecuteAsyncHonorBlockingBudgetBeyondRequestTimeout() throws Exception {
        try (RecordingServer server = new RecordingServer(BIG_FRAMES, Duration.ofMillis(120));
                NativeExecutor executor =
                        NativeExecutor.connectWithOptions(
                                server.url(),
                                NativeTransportOptions.defaults(),
                                System::nanoTime,
                                Duration.ofMillis(40))) {
            assertThrows(NativeProtocolException.class, () -> executor.execute(List.of("PING")));

            List<List<Object>> blockingCommands =
                    List.of(
                            List.of("FLOW.CLAIM_DUE", "jobs", "WORKER", "w", "BLOCK", 500),
                            List.of("FLOW.RECLAIM", "jobs", "WORKER", "w", "BLOCK", 500),
                            List.of("FLOW.SCHEDULE.FIRE_DUE", "BLOCK", 500),
                            List.of("BLPOP", "queue", 1),
                            List.of("BLPOP", "queue", 0),
                            List.of("XREAD", "BLOCK", 500, "STREAMS", "events", "$"),
                            List.of(
                                    "COMMAND_EXEC",
                                    "FLOW.CLAIM_DUE",
                                    "jobs",
                                    "WORKER",
                                    "w",
                                    "BLOCK",
                                    500));
            for (List<Object> command : blockingCommands) {
                String expected = String.valueOf(command.get(0));
                assertEquals(expected, text(executor.execute(command)));
                assertEquals(
                        expected, text(executor.executeAsync(command).get(5, TimeUnit.SECONDS)));
            }

            List<Object> pipelined =
                    executor.pipelineAsync(
                                    List.of(
                                            List.of("BLPOP", "queue", 1),
                                            List.of(
                                                    "FLOW.RECLAIM",
                                                    "jobs",
                                                    "WORKER",
                                                    "w",
                                                    "BLOCK",
                                                    500)))
                            .get(5, TimeUnit.SECONDS);
            assertEquals(List.of("BLPOP", "FLOW.RECLAIM"), texts(pipelined));
        }
    }

    @Test
    void nonBlockingCommandStillTimesOutInExecuteAsync() throws Exception {
        try (RecordingServer server = new RecordingServer(BIG_FRAMES, Duration.ofMillis(150));
                NativeExecutor executor =
                        NativeExecutor.connectWithOptions(
                                server.url(),
                                NativeTransportOptions.defaults(),
                                System::nanoTime,
                                Duration.ofMillis(40))) {
            ExecutionException error =
                    assertThrows(
                            ExecutionException.class,
                            () -> executor.executeAsync(List.of("PING")).get(5, TimeUnit.SECONDS));
            assertTrue(error.getCause() instanceof NativeProtocolException);
        }
    }

    @Test
    void splitsPipelineBatchesContainingLargeObjectArrays() throws Exception {
        long estimated =
                NativeExecutor.encodedBytesAtMost(
                        new Object[] {new byte[20 * 1024], new Object[] {"a".repeat(10 * 1024)}});
        assertTrue(
                estimated >= 50 * 1024, "expected Object[] estimate >= 50 KiB, got " + estimated);

        int maxFrameBytes = 64 * 1024;
        try (RecordingServer server = new RecordingServer(maxFrameBytes);
                NativeExecutor executor = NativeExecutor.connect(server.url())) {
            Object[] payload = {new byte[20 * 1024]};
            List<List<Object>> commands =
                    IntStream.range(0, 10)
                            .<List<Object>>mapToObj(index -> List.of("ECHO", payload))
                            .toList();

            assertEquals(Collections.nCopies(10, "ECHO"), texts(await(executor, commands)));
            assertTrue(server.requests().size() > 1, "commands should split across frames");
            assertTrue(
                    server.largestBody() <= maxFrameBytes,
                    "largest request was " + server.largestBody() + " bytes");
        }
    }

    private static List<Object> await(NativeExecutor executor, List<List<Object>> commands) {
        return executor.pipelineAsync(commands).join();
    }

    private static List<String> texts(List<Object> values) {
        return values.stream().map(NativeBlockingPipelineTest::text).toList();
    }

    private static String text(Object value) {
        return value instanceof byte[] bytes
                ? new String(bytes, StandardCharsets.UTF_8)
                : String.valueOf(value);
    }

    /** Answers every command with its name and records which commands came in each request. */
    private static final class RecordingServer implements AutoCloseable {
        private final ServerSocket listener = new ServerSocket(0);
        private final List<String> requests = Collections.synchronizedList(new ArrayList<>());
        private final int maxFrameBytes;
        private final Duration responseDelay;
        private final AtomicInteger largestBody = new AtomicInteger();

        RecordingServer(int maxFrameBytes) throws IOException {
            this(maxFrameBytes, Duration.ZERO);
        }

        RecordingServer(int maxFrameBytes, Duration responseDelay) throws IOException {
            this.maxFrameBytes = maxFrameBytes;
            this.responseDelay = responseDelay;
            daemon(
                    () -> {
                        while (true) {
                            Socket socket = listener.accept();
                            daemon(() -> serve(socket));
                        }
                    });
        }

        String url() {
            return "ferric://127.0.0.1:" + listener.getLocalPort();
        }

        List<String> requests() {
            return List.copyOf(requests);
        }

        int largestBody() {
            return largestBody.get();
        }

        @Override
        public void close() throws IOException {
            listener.close();
        }

        private void serve(Socket socket) throws IOException {
            try (socket;
                    DataInputStream input = new DataInputStream(socket.getInputStream())) {
                boolean open = true;
                while (open) {
                    open = answerNext(input, socket.getOutputStream());
                }
            }
        }

        private boolean answerNext(DataInputStream input, OutputStream output) throws IOException {
            byte[] header = input.readNBytes(NativeProtocol.HEADER_BYTES);
            if (header.length == 0) {
                return false;
            }
            if (header.length != NativeProtocol.HEADER_BYTES) {
                throw new EOFException("partial header");
            }
            ByteBuffer fields = ByteBuffer.wrap(header);
            byte[] magic = new byte[NativeProtocol.MAGIC.length];
            fields.get(magic);
            assertArrayEquals(NativeProtocol.MAGIC, magic);
            fields.position(NativeProtocol.MAGIC.length + 2);
            int lane = fields.getInt();
            short opcode = fields.getShort();
            long requestId = fields.getLong();
            byte[] body = input.readNBytes(fields.getInt());
            byte[] answer = NativeValueCodec.encode(answer(opcode, body), 1024 * 1024);
            ByteBuffer response =
                    ByteBuffer.allocate(NativeProtocol.HEADER_BYTES + 2 + answer.length);
            response.put(NativeProtocol.MAGIC)
                    .put((byte) NativeProtocol.RESPONSE_VERSION)
                    .put((byte) 0)
                    .putInt(lane)
                    .putShort(opcode)
                    .putLong(requestId)
                    .putInt(2 + answer.length)
                    .putShort((short) NativeProtocol.STATUS_OK)
                    .put(answer);
            output.write(response.array());
            return true;
        }

        private Object answer(int opcode, byte[] body) {
            Map<?, ?> payload = (Map<?, ?>) NativeValueCodec.decode(body);
            if (opcode == NativeProtocol.OP_HELLO) {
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
                                        (long) maxFrameBytes),
                                "response_codecs",
                                Map.of("compact_response_opcodes", Map.of())));
            }
            largestBody.accumulateAndGet(body.length, Math::max);
            if (!responseDelay.isZero()) {
                try {
                    Thread.sleep(responseDelay.toMillis());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            if (opcode != NativeProtocol.OP_PIPELINE) {
                String name =
                        opcode == FlowCommand.SCHEDULE_FIRE_DUE.nativeOpcode().orElseThrow()
                                ? FlowCommand.SCHEDULE_FIRE_DUE.wireName()
                                : text(payload.get("command"));
                requests.add(name);
                return name;
            }
            List<String> names = new ArrayList<>();
            List<Object> results = new ArrayList<>();
            for (Object item : (List<?>) payload.get("commands")) {
                Map<?, ?> command = (Map<?, ?>) ((Map<?, ?>) item).get("body");
                String name = text(command.get("command"));
                names.add(name);
                results.add(
                        "REFUSED".equals(name)
                                ? List.of("error", Map.of("message", "ERR stale flow lease"))
                                : List.of("ok", name));
            }
            requests.add(String.join(" ", names));
            return results;
        }

        private static void daemon(Task task) {
            Thread thread =
                    new Thread(
                            () -> {
                                try {
                                    task.run();
                                } catch (IOException ignored) {
                                    // The test closed its side.
                                }
                            },
                            "recording-server");
            thread.setDaemon(true);
            thread.start();
        }

        @FunctionalInterface
        private interface Task {
            void run() throws IOException;
        }
    }
}
