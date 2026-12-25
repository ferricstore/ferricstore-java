package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.connectJsonAt;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static com.ferricstore.IntegrationTestEnvironment.transportUrl;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** What a worker needs from a real server: leases that are renewed, waiting, and coming back. */
@Timeout(60)
final class WorkerIntegrationTest {
    private final String type = "java-worker-" + suffix();

    @BeforeEach
    void needsAServer() {
        assumeIntegration();
    }

    @Test
    void aJobStaysWithItsWorkerForLongerThanTheLease() {
        try (FerricStoreClient client = connectJson()) {
            Queue queue = new Queue(client, type, "queued");
            queue.enqueue(type, "a.mov");

            QueueWorkerResult result =
                    queue.worker("slow")
                            .leaseMs(900)
                            .runOnce(
                                    film -> {
                                        Thread.sleep(3_000);
                                        assertEquals(List.of(), claim(client, "queued", null));
                                        return "encoded";
                                    });

            assertEquals(new QueueWorkerResult(1, 1, 0, 0), result);
        }
    }

    @Test
    void withoutRenewalTheJobGoesToAnotherWorker() {
        try (FerricStoreClient client = connectJson()) {
            Queue queue = new Queue(client, type, "queued");
            queue.enqueue(type, "a.mov");
            QueueWorker slow = queue.worker("slow").leaseMs(300).leaseRenewal(false);

            assertThrows(
                    StaleLeaseException.class,
                    () ->
                            slow.runOnce(
                                    film -> {
                                        assertEquals(1, claim(client, "queued", 10_000L).size());
                                        return "encoded";
                                    }));
        }
    }

    @Test
    void aWorkerWaitsForWorkInAnyOfItsStates() throws Exception {
        try (FerricStoreClient client = connectJson()) {
            Workflow order =
                    new Workflow(client, type, "paid")
                            .state("paid", ctx -> Outcomes.transition("packed"))
                            .state("packed", ctx -> Outcomes.complete("sent"));
            WorkflowWorker worker = order.worker("w", List.of("paid", "packed")).blockMs(20_000);
            CompletableFuture<Integer> handled = CompletableFuture.supplyAsync(worker::runOnce);
            Thread.sleep(500);

            client.create(CreateOptions.builder(type, type).state("packed").build());

            assertEquals(1, handled.get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void aWaitingClaimDoesNotHoldUpTheRest() {
        assumeFalse(IntegrationTestEnvironment.isHttpIntegration());
        try (FerricStoreClient client = connectJson()) {
            CompletableFuture<List<FlowRecord>> waiting =
                    CompletableFuture.supplyAsync(() -> claim(client, "queued", 5_000L));
            long started = System.nanoTime();
            for (int i = 0; i < 64; i++) {
                assertNull(client.get("missing-" + i, "p" + i));
            }

            assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 3_000);
            client.create(CreateOptions.builder(type, type).state("queued").build());
            assertEquals(type, waiting.join().get(0).id());
        }
    }

    @Test
    void aGovernanceRefusalHasItsReasonAndLeavesTheConnection() {
        try (FerricStoreClient client = connectJson()) {
            FlowGovernance governance = client.flowGovernance();
            String scope = "scope-" + type;
            governance.limitLease(scope, 0, 1, 60_000, 1L, null);
            governance.limitSpend(scope, 0, 1, null);

            FerricStoreException refusal =
                    assertThrows(
                            FerricStoreException.class,
                            () -> governance.limitSpend(scope, 0, 1, null));

            assertTrue(refusal.getMessage().contains("credits exhausted"), refusal.getMessage());
            assertNull(client.get("missing", "p"));
        }
    }

    @Test
    void aFlowWithoutPayloadCanBeStartedAndClaimed() {
        try (FerricStoreClient client = connectJson()) {
            FlowRecord job =
                    client.startAndClaim(
                            StartAndClaimOptions.builder(type, type, "asking", "w").build());

            assertEquals(type, job.id());
        }
    }

    @Test
    void theClientComesBackAfterALostConnection() throws Exception {
        assumeFalse(IntegrationTestEnvironment.isHttpIntegration());
        try (Cable cable = new Cable(URI.create(transportUrl()));
                FerricStoreClient client = connectJsonAt(cable.url())) {
            Queue queue = new Queue(client, type, "queued");
            queue.enqueue(type + "-1", "1");
            cable.cut();
            for (int attempt = 0; ; attempt++) {
                try {
                    queue.enqueue(type + "-2", "2");
                    break;
                } catch (NativeProtocolException lost) {
                    assertTrue(attempt < 5, lost.toString());
                }
            }

            assertEquals(2, queue.worker("w").runOnce(job -> "done").completed());
        }
    }

    private List<FlowRecord> claim(FerricStoreClient client, String state, Long blockMs) {
        ClaimDueOptions.Builder options =
                ClaimDueOptions.builder(type, "other").state(state).limit(1);
        if (blockMs != null) {
            options.blockMs(blockMs);
        }
        return client.claimDue(options.build());
    }

    /** A connection to the server that can be cut. */
    private static final class Cable implements AutoCloseable {
        private final ServerSocket entrance;
        private final URI server;
        private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();

        @SuppressWarnings(
                "PMD.AvoidInstantiatingObjectsInLoops") // one far socket for each near one
        private Cable(URI server) throws IOException {
            this.server = server;
            this.entrance = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            start(
                    () -> {
                        while (true) {
                            Socket near = entrance.accept();
                            Socket far = new Socket(server.getHost(), server.getPort());
                            sockets.addAll(List.of(near, far));
                            start(() -> near.getInputStream().transferTo(far.getOutputStream()));
                            start(() -> far.getInputStream().transferTo(near.getOutputStream()));
                        }
                    });
        }

        private String url() {
            return server.getScheme() + "://127.0.0.1:" + entrance.getLocalPort();
        }

        private void cut() throws IOException {
            for (Socket socket : sockets) {
                socket.close();
            }
            sockets.clear();
        }

        @Override
        public void close() throws IOException {
            entrance.close();
            cut();
        }

        private static void start(Transfer transfer) {
            Thread thread =
                    new Thread(
                            () -> {
                                try {
                                    transfer.run();
                                } catch (IOException expected) {
                                    // The cable is cut or the test is over.
                                }
                            },
                            "cable");
            thread.setDaemon(true);
            thread.start();
        }

        @FunctionalInterface
        private interface Transfer {
            void run() throws IOException;
        }
    }
}
