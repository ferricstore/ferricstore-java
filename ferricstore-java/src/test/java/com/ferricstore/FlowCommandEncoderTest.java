package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class FlowCommandEncoderTest {
    @Test
    void preparesCreateWithNamedValuesAsTypedPayload() {
        byte[] value = {1, 2, 3};

        FlowCommandEncoder.Prepared prepared =
                FlowCommandEncoder.prepare(
                        "FLOW.CREATE",
                        List.of(
                                "flow-1",
                                "TYPE",
                                "order",
                                "STATE",
                                "queued",
                                "VALUE",
                                "document",
                                value,
                                "VALUE_REF",
                                "shared",
                                "ref-1",
                                "IDEMPOTENT",
                                "true"));

        assertEquals(0x0201, prepared.opcode());
        assertEquals("flow-1", prepared.payload().get("id"));
        assertEquals(Map.of("document", value), prepared.payload().get("values"));
        assertEquals(Map.of("shared", "ref-1"), prepared.payload().get("value_refs"));
        assertEquals(true, prepared.payload().get("idempotent"));
    }

    @Test
    void preparesOwnedValuePutAndTerminalNamedValueMutations() {
        FlowCommandEncoder.Prepared put =
                FlowCommandEncoder.prepare(
                        "FLOW.VALUE.PUT",
                        List.of(
                                new byte[] {9},
                                "OWNER_FLOW_ID",
                                "flow-1",
                                "NAME",
                                "document",
                                "OVERRIDE",
                                "true",
                                "NOW",
                                100L));
        FlowCommandEncoder.Prepared complete =
                FlowCommandEncoder.prepare(
                        "FLOW.COMPLETE",
                        List.of(
                                "flow-1",
                                "lease-1",
                                "FENCING",
                                3L,
                                "VALUE",
                                "result",
                                new byte[] {7},
                                "DROP_VALUE",
                                "scratch",
                                "OVERRIDE_VALUE",
                                "result"));

        assertEquals(0x020B, put.opcode());
        assertEquals("document", put.payload().get("name"));
        assertEquals(true, put.payload().get("override"));
        assertEquals(0x0204, complete.opcode());
        Map<?, ?> values = (Map<?, ?>) complete.payload().get("values");
        assertArrayEquals(new byte[] {7}, (byte[]) values.get("result"));
        assertEquals(List.of("scratch"), complete.payload().get("drop_values"));
        assertEquals(List.of("result"), complete.payload().get("override_values"));
    }

    @Test
    void preparesReleaseAsStructuredOpcode0x0261WithExactTypedFields() {
        FlowCommandEncoder.Prepared full =
                FlowCommandEncoder.prepare(
                        "FLOW.RELEASE",
                        List.of(
                                "flow-1",
                                "lease-1",
                                "FENCING",
                                7L,
                                "NOW",
                                100L,
                                "PARTITION",
                                "p1",
                                "RUN_AT",
                                200L,
                                "REASON",
                                "deploy"));
        assertEquals(FlowCommand.RELEASE, full.command());
        assertEquals(0x0261, full.opcode());
        assertEquals(
                Map.of(
                        "id",
                        "flow-1",
                        "lease_token",
                        "lease-1",
                        "fencing_token",
                        7L,
                        "now_ms",
                        100L,
                        "partition_key",
                        "p1",
                        "run_at_ms",
                        200L,
                        "reason",
                        "deploy"),
                full.payload());

        FlowCommandEncoder.Prepared minimal =
                FlowCommandEncoder.prepare(
                        "FLOW.RELEASE", List.of("flow-2", "lease-2", "FENCING", 1L, "NOW", 50L));
        assertEquals(FlowCommand.RELEASE, minimal.command());
        assertEquals(0x0261, minimal.opcode());
        assertEquals(
                Map.of(
                        "id",
                        "flow-2",
                        "lease_token",
                        "lease-2",
                        "fencing_token",
                        1L,
                        "now_ms",
                        50L),
                minimal.payload());
    }

    @Test
    void preparesWorkerHeartbeatAndArchiveCommandsWithV0218Opcodes() {
        FlowCommandEncoder.Prepared heartbeat =
                FlowCommandEncoder.prepare(
                        "FLOW.WORKER_HEARTBEAT",
                        List.of("render", "gpu-1", "TTL", 15_000L, "PARTITIONS", 2, "p1", "p2"));
        assertEquals(FlowCommand.WORKER_HEARTBEAT, heartbeat.command());
        assertEquals(0x0263, heartbeat.opcode());
        assertEquals(
                Map.of(
                        "pool",
                        "render",
                        "worker",
                        "gpu-1",
                        "ttl_ms",
                        15_000L,
                        "partition_keys",
                        List.of("p1", "p2")),
                heartbeat.payload());

        FlowCommandEncoder.Prepared leave =
                FlowCommandEncoder.prepare("FLOW.WORKER_LEAVE", List.of("render", "gpu-1"));
        assertEquals(0x0264, leave.opcode());
        assertEquals(Map.of("pool", "render", "worker", "gpu-1"), leave.payload());

        FlowCommandEncoder.Prepared workers =
                FlowCommandEncoder.prepare("FLOW.WORKERS", List.of("render", "LIMIT", 50));
        assertEquals(0x0265, workers.opcode());
        assertEquals(Map.of("pool", "render", "limit", 50), workers.payload());

        FlowCommandEncoder.Prepared status =
                FlowCommandEncoder.prepare("FLOW.ARCHIVE.STATUS", List.of("OBJECTS", "true"));
        assertEquals(0x0266, status.opcode());
        assertEquals(Map.of("objects", true), status.payload());

        FlowCommandEncoder.Prepared get =
                FlowCommandEncoder.prepare(
                        "FLOW.ARCHIVE.GET",
                        List.of(
                                "inv-1",
                                "PARTITION",
                                "acme",
                                "FROM",
                                100L,
                                "TO",
                                200L,
                                "HISTORY",
                                5,
                                "MAXBYTES",
                                4096L));
        assertEquals(0x0267, get.opcode());
        assertEquals(
                Map.of(
                        "id",
                        "inv-1",
                        "partition_key",
                        "acme",
                        "from_ms",
                        100L,
                        "to_ms",
                        200L,
                        "history",
                        5,
                        "max_bytes",
                        4096L),
                get.payload());

        FlowCommandEncoder.Prepared list =
                FlowCommandEncoder.prepare(
                        "FLOW.ARCHIVE.LIST",
                        List.of(
                                "invoice",
                                "PARTITION",
                                "acme",
                                "STATE",
                                "completed",
                                "FROM",
                                10L,
                                "TO",
                                20L,
                                "LIMIT",
                                25,
                                "CURSOR",
                                "01a2c9ff-03c6-7d45-8cef-054731c16be8:1"));
        assertEquals(0x0268, list.opcode());
        assertEquals(
                Map.of(
                        "type",
                        "invoice",
                        "partition_key",
                        "acme",
                        "state",
                        "completed",
                        "from_ms",
                        10L,
                        "to_ms",
                        20L,
                        "limit",
                        25,
                        "cursor",
                        "01a2c9ff-03c6-7d45-8cef-054731c16be8:1"),
                list.payload());

        FlowCommandEncoder.Prepared restore =
                FlowCommandEncoder.prepare(
                        "FLOW.ARCHIVE.RESTORE",
                        List.of(
                                "inv-1",
                                "PARTITION",
                                "acme",
                                "FROM",
                                10L,
                                "TO",
                                20L,
                                "RETENTION_TTL_MS",
                                86_400_000L));
        assertEquals(0x0269, restore.opcode());
        assertEquals(
                Map.of(
                        "id",
                        "inv-1",
                        "partition_key",
                        "acme",
                        "from_ms",
                        10L,
                        "to_ms",
                        20L,
                        "retention_ttl_ms",
                        86_400_000L),
                restore.payload());

        FlowCommandEncoder.Prepared erase =
                FlowCommandEncoder.prepare(
                        "FLOW.ARCHIVE.ERASE",
                        List.of("inv-1", "PARTITION", "acme", "FROM", 10L, "TO", 20L));
        assertEquals(0x026A, erase.opcode());
        assertEquals(
                Map.of("id", "inv-1", "partition_key", "acme", "from_ms", 10L, "to_ms", 20L),
                erase.payload());
    }
}
