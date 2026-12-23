package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

final class FerricStoreErrorsTest {
    /** What both servers answer, word for word. */
    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "ERR flow already exists | com.ferricstore.FlowAlreadyExistsException",
                "ERR flow not found | com.ferricstore.FlowNotFoundException",
                "ERR stale flow lease | com.ferricstore.StaleLeaseException",
                "ERR stale lease | com.ferricstore.StaleLeaseException",
                "ERR flow lease token mismatch | com.ferricstore.StaleLeaseException",
                "ERR flow fencing token mismatch | com.ferricstore.StaleLeaseException",
                "ERR flow wrong state | com.ferricstore.FlowWrongStateException",
                "ERR flow state mismatch | com.ferricstore.FlowWrongStateException",
                "DISTLOCK lock is held by another owner | com.ferricstore.LockHeldException",
                "ERR lock is held by another owner | com.ferricstore.LockHeldException",
                "DISTLOCK caller is not the lock owner | com.ferricstore.LockNotOwnedException",
                "DISTLOCK lock does not exist or has expired | com.ferricstore.LockNotOwnedException",
                "ERR fetch_or_compute token is not the current lock owner"
                        + " | com.ferricstore.LockNotOwnedException",
                "BUSY flow shards are overloaded, retry later"
                        + " | com.ferricstore.OverloadedException",
                "ERR syntax error | com.ferricstore.InvalidCommandException",
                "ERR wrong number of arguments for 'get' command"
                        + " | com.ferricstore.InvalidCommandException"
            })
    void namesWhatTheServerRefused(String message, String type) {
        NativeServerException answer = nativeAnswer(NativeProtocol.STATUS_ERROR, message);

        FerricStoreException mapped = FerricStoreErrors.map(answer);

        assertEquals(type, mapped.getClass().getName());
        assertSame(answer, mapped.getCause());
        assertEquals(answer.getMessage(), mapped.getMessage());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "BUSYGROUP Consumer Group name already exists",
                "ERR stale flow governance release outbox cursor",
                "ERR stale flow policy generation",
                "ERR flow approval not found",
                "ERR flow schedule not found",
                "ERR flow budget reservation id already exists",
                "ERR native command is not blocking",
                "ERR no leader is known; try again",
                "ERR FQL1 invalid syntax",
                "ERR unknown command 'FLOW.RELEASE'"
            })
    void leavesAnAnswerWithNoTypeOfItsOwnAsItIs(String message) {
        NativeServerException answer = nativeAnswer(NativeProtocol.STATUS_ERROR, message);

        assertSame(answer, FerricStoreErrors.map(answer));
    }

    @Test
    void aBusyAnswerKeepsWhatItSaysAboutTryingAgain() {
        NativeServerException answer =
                new NativeServerException(
                        NativeProtocol.STATUS_BUSY,
                        Map.of(
                                "message",
                                "shard queue is full",
                                "safe_to_retry",
                                true,
                                "retry_after_ms",
                                100L));

        OverloadedException mapped =
                assertInstanceOf(OverloadedException.class, FerricStoreErrors.map(answer));

        assertEquals(100L, mapped.retryAfterMs());
        assertEquals(RequestDelivery.REJECTED, mapped.delivery());
    }

    @Test
    void anOverloadWithNoAnswerBehindItKnowsNothing() {
        OverloadedException own = new OverloadedException("too busy", null);

        assertEquals(null, own.retryAfterMs());
        assertEquals(RequestDelivery.UNKNOWN, own.delivery());
    }

    @Test
    void httpThrowsTheTypesFromSingleAsynchronousAndPipelinedCommands() throws Exception {
        HttpServer server =
                HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        byte[] body =
                ("{\"encoding\":\"ferricstore-json-v1\",\"results\":[{\"status\":\"error\",\"error\":"
                                + "{\"code\":\"error\",\"message\":\"ERR stale flow lease\"}}]}")
                        .getBytes(StandardCharsets.UTF_8);
        server.createContext(
                "/",
                exchange -> {
                    exchange.getRequestBody().readAllBytes();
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
            List<Object> command = List.of("FLOW.COMPLETE", "flow-1", "lease-1");
            StaleLeaseException stale =
                    assertThrows(
                            StaleLeaseException.class, () -> client.command(command.toArray()));
            assertInstanceOf(HttpCommandException.class, stale.getCause());
            assertThrows(StaleLeaseException.class, () -> client.pipeline(List.of(command)));
            CompletionException later =
                    assertThrows(
                            CompletionException.class,
                            () -> client.commandAsync(command.toArray()).join());
            assertInstanceOf(StaleLeaseException.class, later.getCause());
        } finally {
            server.stop(0);
        }
    }

    private static NativeServerException nativeAnswer(int status, String message) {
        return new NativeServerException(status, Map.of("code", "error", "message", message));
    }
}
