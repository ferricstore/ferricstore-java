package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The server does the commands of a lane in order, so a command that waits needs its own. */
@Timeout(20)
final class WaitingLanesTest {
    private static final long SHARED_LANES = 32;

    @Test
    void aLaneIsUsedAgainOnceItIsFree() {
        WaitingLanes lanes = new WaitingLanes(33);

        assertEquals(33, lanes.take(0, 1));
        assertEquals(34, lanes.take(0, 1));
        lanes.giveBack(34, 0);
        assertEquals(34, lanes.take(0, 1));
        lanes.giveBack(33, 100);
        assertEquals(35, lanes.take(50, 1), "33 is busy until 100");
        assertEquals(33, lanes.take(100, 1));
    }

    @Test
    void withoutAFreeLaneTheCommandSharesOne() {
        WaitingLanes lanes = new WaitingLanes(33);
        for (int taken = 0; taken < WaitingLanes.MAX; taken++) {
            lanes.take(0, 7);
        }

        assertEquals(7, lanes.take(0, 7));
        lanes.giveBack(7, 0);
        assertEquals(7, lanes.take(0, 7), "a shared lane is not kept for waiting");
    }

    @Test
    void commandsThatWaitHaveTheirOwnLanes() throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            CompletableFuture<Void> served =
                    CompletableFuture.runAsync(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    NativeFrame hello = NativeExecutorTest.readRequest(socket);
                                    answer(socket, hello, NativeExecutorTest.hello(false, 4096));
                                    NativeFrame claim = NativeExecutorTest.readRequest(socket);
                                    NativeFrame pop = NativeExecutorTest.readRequest(socket);
                                    NativeFrame get = NativeExecutorTest.readRequest(socket);
                                    assertTrue(claim.identity().laneId() > SHARED_LANES);
                                    assertTrue(pop.identity().laneId() > SHARED_LANES);
                                    assertNotEquals(
                                            claim.identity().laneId(), pop.identity().laneId());
                                    assertTrue(get.identity().laneId() <= SHARED_LANES);
                                    answer(socket, claim, List.of());
                                    answer(socket, get, "value");
                                    NativeFrame next = NativeExecutorTest.readRequest(socket);
                                    assertEquals(
                                            claim.identity().laneId(), next.identity().laneId());
                                    answer(socket, next, List.of());
                                    answer(socket, pop, List.of("queue", "a"));
                                } catch (java.io.IOException failure) {
                                    throw new java.io.UncheckedIOException(failure);
                                }
                            });
            try (NativeExecutor executor =
                            NativeExecutor.connect("ferric://127.0.0.1:" + server.getLocalPort());
                    FerricStoreClient client = FerricStoreClient.fromExecutor(executor)) {
                CompletableFuture<Object> claim = executor.executeAsync(claim());
                CompletableFuture<Object> pop =
                        executor.executeAsync(List.of("BLPOP", "queue", "10"));
                assertEquals("value", Resp.string(client.command("GET", "queue")));
                claim.get(5, TimeUnit.SECONDS);
                executor.executeAsync(claim()).get(5, TimeUnit.SECONDS);
                pop.get(5, TimeUnit.SECONDS);
            }
            served.get(5, TimeUnit.SECONDS);
        }
    }

    private static List<Object> claim() {
        return List.of("FLOW.CLAIM_DUE", "mail", "WORKER", "w", "LIMIT", 1, "BLOCK", 10_000);
    }

    private static void answer(Socket socket, NativeFrame request, Object value)
            throws java.io.IOException {
        NativeExecutorTest.writeResponse(
                socket, request.identity(), 0, NativeProtocol.STATUS_OK, value);
    }
}
