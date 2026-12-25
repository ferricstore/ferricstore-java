package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
        private final CountDownLatch hanging = new CountDownLatch(1);
        private final List<Socket> open = new java.util.concurrent.CopyOnWriteArrayList<>();

        private Server() throws IOException {
            this(0);
        }

        private Server(int port) throws IOException {
            listener = new ServerSocket(port, 50, InetAddress.getLoopbackAddress());
            start(this::accept);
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
                    answer = NativeExecutorTest.hello(false, 4096);
                } else if (request.identity().opcode() == NativeProtocol.OP_PIPELINE) {
                    answer =
                            List.of(List.of("ok", number + " GET"), List.of("ok", number + " GET"));
                } else {
                    Object body = NativeValueCodec.decode(request.body());
                    String command = Resp.string(((java.util.Map<?, ?>) body).get("command"));
                    if ("DROP".equals(command)) {
                        return;
                    }
                    if ("HANG".equals(command)) {
                        hanging.countDown();
                        continue;
                    }
                    answer = number + " " + command;
                }
                NativeExecutorTest.writeResponse(
                        socket, request.identity(), 0, NativeProtocol.STATUS_OK, answer);
            }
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
