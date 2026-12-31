package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class FlowArchiveTest {
    @Test
    void validatesPolicyArchiveClassAndPreservesOmittedBehavior() {
        // Valid classes.
        FlowPolicyOptions set = FlowPolicyOptions.builder().archive("audit-2026").build();
        assertTrue(set.archivePresent());
        assertEquals("audit-2026", set.archive());

        FlowPolicyOptions clear = FlowPolicyOptions.builder().clearArchive().build();
        assertTrue(clear.archivePresent());
        assertNull(clear.archive());

        FlowPolicyOptions omitted = FlowPolicyOptions.builder().retentionTtlMs(1_000).build();
        assertFalse(omitted.archivePresent());
        assertNull(omitted.archive());

        // Invalid classes & state-scoped refusal.
        assertThrows(IllegalArgumentException.class, () -> FlowPolicyOptions.builder().archive(""));
        assertThrows(
                IllegalArgumentException.class, () -> FlowPolicyOptions.builder().archive("none"));
        assertThrows(
                IllegalArgumentException.class, () -> FlowPolicyOptions.builder().archive("Audit"));
        assertThrows(
                IllegalArgumentException.class,
                () -> FlowPolicyOptions.builder().archive("bad_class"));
        assertThrows(
                IllegalArgumentException.class,
                () -> FlowPolicyOptions.builder().archive("a".repeat(33)));
        assertThrows(
                IllegalArgumentException.class,
                () -> FlowPolicyOptions.builder().state("queued").archive("audit").build());
        assertThrows(
                IllegalArgumentException.class,
                () -> FlowPolicyOptions.builder().state("queued").clearArchive().build());

        // Wire commands: set -> ARCHIVE audit, clear -> ARCHIVE NONE, omitted -> no ARCHIVE token.
        List<List<Object>> sent = new ArrayList<>();
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            sent.add(List.copyOf(command));
                            return Map.of(
                                    "type",
                                    "invoice".getBytes(StandardCharsets.UTF_8),
                                    "generation",
                                    1L,
                                    "archive",
                                    "audit".getBytes(StandardCharsets.UTF_8));
                        });

        Object setResp = client.installPolicy("invoice", set);
        assertEquals(List.of("FLOW.POLICY.SET", "invoice", "ARCHIVE", "audit-2026"), sent.get(0));
        assertEquals("audit", FlowPolicy.from(setResp).archive());

        client.installPolicy("invoice", clear);
        assertEquals(List.of("FLOW.POLICY.SET", "invoice", "ARCHIVE", "NONE"), sent.get(1));

        client.installPolicy("invoice", omitted);
        assertFalse(sent.get(2).contains("ARCHIVE"));

        Map<String, Object> got = client.policyGet("invoice", null);
        assertEquals("audit", got.get("archive"));
        assertEquals("audit", FlowPolicy.from(got).archive());
        assertEquals(1L, FlowPolicy.from(got).generation());
    }

    @Test
    void validatesArchiveCommandOptions() {
        assertThrows(IllegalArgumentException.class, () -> new ArchiveGetOptions(" "));
        assertThrows(
                IllegalArgumentException.class,
                () -> ArchiveGetOptions.builder("f1").partitionKey("").build());
        assertThrows(
                IllegalArgumentException.class,
                () -> ArchiveGetOptions.builder("f1").fromMs(200).toMs(100).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> ArchiveGetOptions.builder("f1").history(10_001));
        assertThrows(
                IllegalArgumentException.class, () -> ArchiveGetOptions.builder("f1").history(-1));
        assertThrows(
                IllegalArgumentException.class, () -> ArchiveGetOptions.builder("f1").maxBytes(-1));

        assertThrows(IllegalArgumentException.class, () -> ArchiveListOptions.builder(" ").build());
        assertThrows(
                IllegalArgumentException.class,
                () -> ArchiveListOptions.builder("t").fromMs(50).toMs(10).build());
        assertThrows(
                IllegalArgumentException.class, () -> ArchiveListOptions.builder("t").limit(0));
        assertThrows(
                IllegalArgumentException.class, () -> ArchiveListOptions.builder("t").limit(1_001));

        assertThrows(
                IllegalArgumentException.class,
                () -> ArchiveRestoreOptions.builder("f1").retentionTtlMs(0));
        assertThrows(
                IllegalArgumentException.class,
                () -> ArchiveRestoreOptions.builder("f1").fromMs(10).toMs(5).build());

        assertEquals(Duration.ofSeconds(60), ArchiveEraseOptions.builder("f1").build().timeout());
        assertThrows(
                IllegalArgumentException.class,
                () -> ArchiveEraseOptions.builder("f1").timeout(Duration.ZERO));
        assertThrows(
                IllegalArgumentException.class,
                () -> ArchiveEraseOptions.builder("f1").timeout(Duration.ofSeconds(-1)));
    }

    @Test
    void nativeCapabilityGateRefusesArchiveAndPolicyArchiveLocallyOnPre0218Servers()
            throws Exception {
        List<NativeFrame> sent =
                MockNativeServerSupport.runSession(
                        MockNativeServerSupport.helloMap(true, true, true, false),
                        req -> "OK",
                        client -> {
                            FlowArchiveUnsupportedException statusErr =
                                    assertThrows(
                                            FlowArchiveUnsupportedException.class,
                                            client::archiveStatus);
                            assertTrue(
                                    statusErr.getMessage().contains("0.2.18"),
                                    statusErr.getMessage());

                            assertThrows(
                                    FlowArchiveUnsupportedException.class,
                                    () -> client.archiveGet("f1"));
                            assertThrows(
                                    FlowArchiveUnsupportedException.class,
                                    () ->
                                            client.archiveList(
                                                    ArchiveListOptions.builder("inv").build()));
                            assertThrows(
                                    FlowArchiveUnsupportedException.class,
                                    () ->
                                            client.iterateArchiveList(
                                                    ArchiveListOptions.builder("inv").build()));
                            assertThrows(
                                    FlowArchiveUnsupportedException.class,
                                    () ->
                                            client.archiveRestore(
                                                    ArchiveRestoreOptions.builder("f1").build()));
                            assertThrows(
                                    FlowArchiveUnsupportedException.class,
                                    () ->
                                            client.archiveErase(
                                                    ArchiveEraseOptions.builder("f1").build()));
                            assertThrows(
                                    FlowArchiveUnsupportedException.class,
                                    () ->
                                            client.installPolicy(
                                                    "inv",
                                                    FlowPolicyOptions.builder()
                                                            .archive("audit")
                                                            .build()));
                            assertThrows(
                                    FlowArchiveUnsupportedException.class,
                                    () ->
                                            client.installPolicy(
                                                    "inv",
                                                    FlowPolicyOptions.builder()
                                                            .clearArchive()
                                                            .build()));

                            // Policy without archive MUST still succeed on pre-0.2.18 servers!
                            assertNotNull(
                                    client.installPolicy(
                                            "inv",
                                            FlowPolicyOptions.builder()
                                                    .retentionTtlMs(10_000)
                                                    .build()));
                        });
        assertEquals(1, sent.size());
    }

    @Test
    void nativeServerWithFlowArchiveCapabilityReceivesOpcodes0x0266To0x026A() throws Exception {
        List<NativeFrame> sent =
                MockNativeServerSupport.runSession(
                        MockNativeServerSupport.helloMap(true, true, true, true),
                        req ->
                                switch (req.identity().opcode()) {
                                    case NativeProtocol.OP_FLOW_ARCHIVE_STATUS ->
                                            Map.of(
                                                    "configured",
                                                    true,
                                                    "classes",
                                                    List.of(),
                                                    "objects",
                                                    List.of("audit/flows/a.fpk"));
                                    case NativeProtocol.OP_FLOW_ARCHIVE_GET -> null;
                                    case NativeProtocol.OP_FLOW_ARCHIVE_LIST ->
                                            Map.of("flows", List.of(), "unreadable", List.of());
                                    case NativeProtocol.OP_FLOW_ARCHIVE_RESTORE ->
                                            sampleArchivedFlowMap(false);
                                    case NativeProtocol.OP_FLOW_ARCHIVE_ERASE ->
                                            Map.of("flows", 1L, "packs", 1L, "node", "finished");
                                    default -> "OK";
                                },
                        client -> {
                            ArchiveStatus status =
                                    client.archiveStatus(ArchiveStatusOptions.withObjects());
                            assertTrue(status.configured());
                            assertEquals(List.of("audit/flows/a.fpk"), status.objects());

                            assertNull(client.archiveGet("missing"));
                            assertTrue(
                                    client.archiveList(ArchiveListOptions.builder("inv").build())
                                            .flows()
                                            .isEmpty());
                            ArchivedFlow restored =
                                    client.archiveRestore(
                                            ArchiveRestoreOptions.builder("inv-1").build());
                            assertEquals("inv-1", restored.flow().id());
                            ArchiveEraseResult erased =
                                    client.archiveErase(
                                            ArchiveEraseOptions.builder("inv-1").build());
                            assertEquals(1L, erased.flows());
                            assertEquals(ArchiveEraseResult.NODE_FINISHED, erased.node());
                        });

        assertEquals(
                List.of(
                        NativeProtocol.OP_FLOW_ARCHIVE_STATUS,
                        NativeProtocol.OP_FLOW_ARCHIVE_GET,
                        NativeProtocol.OP_FLOW_ARCHIVE_LIST,
                        NativeProtocol.OP_FLOW_ARCHIVE_RESTORE,
                        NativeProtocol.OP_FLOW_ARCHIVE_ERASE),
                sent.stream().map(frame -> frame.identity().opcode()).toList());
    }

    @Test
    void decodesArchiveStatusAndClassMetrics() {
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            Map<String, Object> cls = new LinkedHashMap<>();
                            cls.put("class", "audit".getBytes(StandardCharsets.UTF_8));
                            cls.put("packs", 2L);
                            cls.put("flows", 15L);
                            cls.put("bytes", 4096L);
                            cls.put("raw_bytes", 16384L);
                            cls.put("finished_from_ms", 1000L);
                            cls.put("finished_to_ms", 2000L);
                            cls.put("begun", 0L);
                            cls.put("waiting", 3L);
                            cls.put("waiting_bytes", 512L);
                            cls.put("waiting_since_ms", 2100L);
                            cls.put("unreadable", 1L);
                            Map<String, Object> resp = new LinkedHashMap<>();
                            resp.put("configured", true);
                            resp.put("classes", List.of(cls));
                            resp.put("last_error", "timeout");
                            resp.put("last_error_at_ms", 2200L);
                            return resp;
                        },
                        new JsonCodec());

        ArchiveStatus status = client.archiveStatus();
        assertTrue(status.configured());
        assertEquals("timeout", status.lastError());
        assertEquals(2200L, status.lastErrorAtMs());
        assertNull(status.objects());
        assertEquals(1, status.classes().size());
        ArchiveClassStatus cls = status.classes().get(0);
        assertEquals("audit", cls.className());
        assertEquals(2L, cls.packs());
        assertEquals(15L, cls.flows());
        assertEquals(4096L, cls.bytes());
        assertEquals(16384L, cls.rawBytes());
        assertEquals(1000L, cls.finishedFromMs());
        assertEquals(2000L, cls.finishedToMs());
        assertEquals(3L, cls.waiting());
        assertEquals(512L, cls.waitingBytes());
        assertEquals(2100L, cls.waitingSinceMs());
        assertEquals(1L, cls.unreadable());
    }

    @Test
    void decodesArchiveGetAndNeverConvertsErrorsToNullOrFallsBackFromGet() {
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            String name = String.valueOf(command.get(0));
                            if ("FLOW.ARCHIVE.GET".equals(name)) {
                                String id = String.valueOf(command.get(1));
                                if ("missing".equals(id)) {
                                    return null;
                                }
                                if ("frozen".equals(id)) {
                                    throw new FerricStoreException(
                                            "ERR archive object audit/flows/x.fpk must be thawed");
                                }
                                return sampleArchivedFlowMap(true);
                            }
                            if ("FLOW.GET".equals(name)) {
                                return null;
                            }
                            return Map.of("flows", 0L, "packs", 0L);
                        },
                        new JsonCodec());

        ArchivedFlow found =
                client.archiveGet(
                        ArchiveGetOptions.builder("inv-1").partitionKey("acme").history(1).build());
        assertNotNull(found);
        assertEquals("inv-1", found.flow().id());
        assertEquals(Map.of("amount", 42), found.flow().payload());
        assertEquals(Map.of("status", "paid"), found.result());
        assertEquals("audit", found.archive().className());
        assertEquals("01a2c9ff-03c6-7d45-8cef-054731c16be8", found.archive().pack());
        assertEquals(
                List.of(new UnreadableArchivePack("pack-bad", "damaged")),
                found.archive().unreadable());
        assertNotNull(found.history());
        assertEquals(1, found.history().size());

        // archiveGet returns null ONLY when server returns null; errors NEVER become null!
        assertNull(client.archiveGet("missing"));
        assertThrows(FerricStoreException.class, () -> client.archiveGet("frozen"));

        // get() NEVER falls back to archive!
        assertNull(client.get("inv-1", "acme"));
    }

    @Test
    void iterateArchiveListPagesAcrossEmptyPagesAndDeduplicatesPartitionIdVersion() {
        AtomicInteger pageCalls = new AtomicInteger();
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            int page = pageCalls.incrementAndGet();
                            if (page == 1) {
                                return Map.of(
                                        "flows",
                                        List.of(
                                                summaryMap("f1", "p1", 3L, "pack-3"),
                                                summaryMap("f2", "p1", 2L, "pack-3")),
                                        "cursor",
                                        "pack-3:2",
                                        "unreadable",
                                        List.of());
                            }
                            if (page == 2) {
                                // Empty page with non-null cursor -> MUST keep paging!
                                return Map.of(
                                        "flows",
                                        List.of(),
                                        "cursor",
                                        "pack-2:0",
                                        "unreadable",
                                        List.of());
                            }
                            // Page 3: duplicate (p1, f1, 3) dropped, different version (p1, f1, 2)
                            // kept, different partition (p2, f1, 3) kept!
                            Map<String, Object> last = new LinkedHashMap<>();
                            last.put(
                                    "flows",
                                    List.of(
                                            summaryMap("f1", "p1", 3L, "pack-1"),
                                            summaryMap("f1", "p1", 2L, "pack-1"),
                                            summaryMap("f1", "p2", 3L, "pack-1")));
                            last.put("cursor", null);
                            last.put("unreadable", List.of());
                            return last;
                        });

        List<ArchivedFlowSummary> all = new ArrayList<>();
        Iterator<ArchivedFlowSummary> iter =
                client.iterateArchiveList(ArchiveListOptions.builder("invoice").build()).iterator();
        while (iter.hasNext()) {
            all.add(iter.next());
        }
        assertThrows(NoSuchElementException.class, iter::next);

        assertEquals(3, pageCalls.get());
        assertEquals(4, all.size());
        assertEquals("f1", all.get(0).id());
        assertEquals("pack-3", all.get(0).pack()); // newest pack wins!
        assertEquals("f2", all.get(1).id());
        assertEquals("f1", all.get(2).id());
        assertEquals(2L, all.get(2).version());
        assertEquals("p2", all.get(3).partitionKey());
        assertEquals(3L, all.get(3).version());
    }

    @Test
    void classifiesRestoreErrorsAndPropagatesEraseErrors() {
        assertRestoreError("ERR flow already exists", FlowAlreadyExistsException.class);
        assertRestoreError("ERR flow not found", FlowNotFoundException.class);

        ArchiveLaterRunUnavailableException damaged =
                assertRestoreError(
                        "ERR a later Flow of the id may be in a pack that cannot be read, pack-9",
                        ArchiveLaterRunUnavailableException.class);
        assertFalse(damaged.deleted());

        ArchiveLaterRunUnavailableException deleted =
                assertRestoreError(
                        "ERR a later Flow of the id was in pack-9 and is deleted; TO says which one"
                                + " is meant",
                        ArchiveLaterRunUnavailableException.class);
        assertTrue(deleted.deleted());

        FerricStoreClient busyClient =
                FerricStoreClient.fromExecutor(
                        command -> {
                            throw FerricStoreErrors.map(
                                    new HttpCommandException(
                                            "BUSY archive busy",
                                            "busy",
                                            true,
                                            true,
                                            500L,
                                            Map.of()));
                        });
        OverloadedException busyRestore =
                assertThrows(
                        OverloadedException.class,
                        () ->
                                busyClient.archiveRestore(
                                        ArchiveRestoreOptions.builder("f1").build()));
        assertEquals(500L, busyRestore.retryAfterMs());

        // Erase NEVER swallows errors or timeouts!
        FerricStoreClient partialEraseClient =
                FerricStoreClient.fromExecutor(
                        command -> {
                            throw new FerricStoreException(
                                    "ERR not all is erased: there are packs it did not look into in"
                                            + " 20 seconds; ask again");
                        });
        FerricStoreException eraseErr =
                assertThrows(
                        FerricStoreException.class,
                        () ->
                                partialEraseClient.archiveErase(
                                        ArchiveEraseOptions.builder("f1").build()));
        assertTrue(eraseErr.getMessage().contains("not all is erased"));
    }

    private static <T extends Throwable> T assertRestoreError(
            String serverMessage, Class<T> expectedType) {
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            throw FerricStoreErrors.map(
                                    new NativeServerException(
                                            NativeProtocol.STATUS_ERROR,
                                            Map.of("code", "error", "message", serverMessage)));
                        });
        return assertThrows(
                expectedType,
                () -> client.archiveRestore(ArchiveRestoreOptions.builder("f1").build()));
    }

    private static Map<String, Object> sampleArchivedFlowMap(boolean includeHistory) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("id", "inv-1".getBytes(StandardCharsets.UTF_8));
        map.put("type", "invoice".getBytes(StandardCharsets.UTF_8));
        map.put("state", "completed".getBytes(StandardCharsets.UTF_8));
        map.put("partition_key", "acme".getBytes(StandardCharsets.UTF_8));
        map.put("payload", "{\"amount\":42}".getBytes(StandardCharsets.UTF_8));
        map.put("result", "{\"status\":\"paid\"}".getBytes(StandardCharsets.UTF_8));
        map.put("fencing_token", 1L);
        map.put("version", 3L);
        map.put(
                "archive",
                Map.of(
                        "class",
                        "audit".getBytes(StandardCharsets.UTF_8),
                        "pack",
                        "01a2c9ff-03c6-7d45-8cef-054731c16be8".getBytes(StandardCharsets.UTF_8),
                        "unreadable",
                        List.of(Map.of("pack", "pack-bad", "why", "damaged"))));
        if (includeHistory) {
            map.put(
                    "history",
                    List.of(
                            List.of(
                                    "1798149437993-3",
                                    Map.of("event", "completed", "state", "completed"))));
        }
        return map;
    }

    private static Map<String, Object> summaryMap(
            String id, String partition, long version, String pack) {
        return Map.of(
                "id",
                id,
                "partition_key",
                partition,
                "type",
                "invoice",
                "state",
                "completed",
                "created_at_ms",
                1000L,
                "finished_at_ms",
                2000L,
                "version",
                version,
                "class",
                "audit",
                "pack",
                pack);
    }
}
