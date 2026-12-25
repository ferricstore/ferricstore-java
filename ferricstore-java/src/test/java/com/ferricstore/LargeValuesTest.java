package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Values over the 64 KiB that ferricstore2 sends without being asked for more. */
final class LargeValuesTest {
    private static final long SERVER_LIMIT = 65_536;
    private static final String LARGE = "x".repeat(200_000);
    private static final String STEP = "charge-customer:v1";
    private static final String STEP_VALUE =
            "__ferricstore_step__:sha256:"
                    + "ea8eb3a35639b63a2fd520c0ec03b3c5508553f55f02f6e52e8ac5d9e37121b7";

    @Test
    void comeWholeWhenNoLimitIsGiven() {
        FerricStoreClient client = client(Long.MAX_VALUE);

        assertEquals(List.of(LARGE), client.valueMGet(List.of("ref-1")));
        assertEquals(List.of(LARGE), client.valueMGet(List.of("ref-1"), null));
    }

    @Test
    void areLeftOutWithTheirSizeWhenTheyPassTheLimit() {
        Object left = client(Long.MAX_VALUE).valueMGet(List.of("ref-1"), 1_000L).get(0);

        assertEquals(200_000L, ((Map<?, ?>) left).get("value_size"));
    }

    @Test
    void areTheResultOfAStepThatWasDoneBefore() {
        assertEquals(LARGE, replay(client(Long.MAX_VALUE)).result());
    }

    @Test
    void neverGiveTheirSizeForTheResultOfAStep() {
        FerricStoreException failure =
                assertThrows(FerricStoreException.class, () -> replay(client(SERVER_LIMIT)));

        assertTrue(failure.getMessage().contains("missing or invalid"), failure.getMessage());
    }

    @Test
    void reachTheHandlerOfAWorkflow() {
        FlowRecord flow = Resp.record(flow(), new StringCodec());

        assertEquals(LARGE, new WorkflowContext(client(Long.MAX_VALUE), flow, "a").value("report"));
    }

    @Test
    void comeFromAChildAsItsResult() {
        ChildGroupResults group = client(Long.MAX_VALUE).childResults("flow-1", "p", "reports");

        assertEquals(LARGE, group.children().get(0).result());
    }

    private static DurableStepResult<String> replay(FerricStoreClient client) {
        ClaimedItem job =
                new ClaimedItem(
                        "flow-1", "lease-1", 7, "p", "report", "running", "written", null, null);
        return client.step(
                job,
                STEP,
                () -> {
                    throw new IllegalStateException("a step that was done ran again");
                },
                "written",
                String.class);
    }

    private static Map<String, Object> flow() {
        return Map.of(
                "id", "flow-1",
                "type", "report",
                "state", "running",
                "run_state", "written",
                "partition_key", "p",
                "lease_token", bytes("lease-1"),
                "fencing_token", 7L,
                "value_refs",
                        Map.of(
                                "report",
                                Map.of("ref", "ref-1"),
                                STEP_VALUE,
                                Map.of("ref", "ref-1")),
                "child_groups",
                        Map.of(
                                "reports",
                                Map.of(
                                        "wait", "all",
                                        "children", Map.of("child-1", "completed"),
                                        "results", Map.of("child-1", Map.of("result_ref", "ref-1")),
                                        "summary",
                                                Map.of(
                                                        "total", 1L,
                                                        "completed", 1L,
                                                        "failed", 0L,
                                                        "cancelled", 0L))));
    }

    /** A server with one large value, which sends only its size when it passes the limit. */
    private static FerricStoreClient client(long largest) {
        CommandExecutor server =
                command -> {
                    if (!"FLOW.VALUE.MGET".equals(command.get(0))) {
                        return flow();
                    }
                    int option = command.indexOf("MAX_BYTES");
                    long limit =
                            option < 0
                                    ? SERVER_LIMIT
                                    : ((Number) command.get(option + 1)).longValue();
                    if (LARGE.length() <= Math.min(limit, largest)) {
                        return List.of(bytes(LARGE));
                    }
                    return List.of(
                            Map.of(
                                    "ref",
                                    "ref-1",
                                    "value_size",
                                    (long) LARGE.length(),
                                    "value_omitted",
                                    true));
                };
        return FerricStoreClient.fromExecutor(server, new StringCodec());
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
