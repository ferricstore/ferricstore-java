package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class NativeCompactFlowCodecTest {
    @Test
    void decodesCompactFlowRecordKnownAndExtensionFieldsAndRejectsInvalid() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_FLOW_RECORD);
            out.writeInt(5);
            out.writeByte(1); // id
            out.write(NativeValueCodec.encode("flow-1", 4096));
            out.writeByte(2); // type
            out.write(NativeValueCodec.encode("orders", 4096));
            out.writeByte(3); // state
            out.write(NativeValueCodec.encode("queued", 4096));
            out.writeByte(4); // version
            out.write(NativeValueCodec.encode(7L, 4096));
            out.writeByte(0); // extension field
            writeBin(out, "custom_tag");
            out.write(NativeValueCodec.encode("alpha", 4096));
        }

        NativeResponseCodec.Response response =
                NativeCompactResponseCodec.decode("flow_record_v1", bytes.toByteArray());
        Map<String, Object> record = Resp.map(response.value());
        assertEquals("flow-1", Resp.string(record.get("id")));
        assertEquals("orders", Resp.string(record.get("type")));
        assertEquals("queued", Resp.string(record.get("state")));
        assertEquals(7L, record.get("version"));
        assertEquals("alpha", Resp.string(record.get("custom_tag")));

        // Duplicate field id must be rejected.
        bytes.reset();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_FLOW_RECORD);
            out.writeInt(2);
            out.writeByte(1);
            out.write(NativeValueCodec.encode("a", 1024));
            out.writeByte(1);
            out.write(NativeValueCodec.encode("b", 1024));
        }
        assertThrows(
                NativeProtocolException.class,
                () -> NativeCompactResponseCodec.decode("flow_record_v1", bytes.toByteArray()));

        // Unknown field id (> 41) must be rejected.
        bytes.reset();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_FLOW_RECORD);
            out.writeInt(1);
            out.writeByte(99);
            out.write(NativeValueCodec.encode("a", 1024));
        }
        assertThrows(
                NativeProtocolException.class,
                () -> NativeCompactResponseCodec.decode("flow_record_v1", bytes.toByteArray()));
    }

    @Test
    void decodesCompactFlowQueryResultRecordsAndCount() throws Exception {
        String cursor = "fqc1_0123456789abcdef";
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_FLOW_QUERY_RESULT);
            out.writeByte(0); // records
            out.writeByte(0); // authoritative
            out.writeByte(0); // current
            out.writeByte(0); // complete
            out.writeByte(2); // authenticated_seek
            long[] usage = {1, 1, 5, 1024, 1, 2, 0, 1, 128, 256, 42};
            for (long value : usage) {
                out.writeLong(value);
            }
            out.writeByte(1); // has_more = true
            writeBin(out, cursor);
            out.writeInt(1); // 1 record
            int bitmap = (1 << 0) | (1 << 1) | (1 << 2) | (1 << 3);
            out.writeInt(bitmap);
            out.write(NativeValueCodec.encode("flow-1", 1024));
            out.write(NativeValueCodec.encode("orders", 1024));
            out.write(NativeValueCodec.encode("queued", 1024));
            out.write(NativeValueCodec.encode(3L, 1024));
        }

        NativeResponseCodec.Response response =
                NativeCompactResponseCodec.decode("flow_query_result_v1", bytes.toByteArray());
        Map<String, Object> envelope = Resp.map(response.value());
        assertEquals("ferric.flow.query.result/v1", envelope.get("version"));
        Map<String, Object> page = Resp.map(envelope.get("page"));
        assertEquals(true, page.get("has_more"));
        assertEquals(cursor, Resp.string(page.get("cursor")));
        List<Map<String, Object>> records = Resp.maps(envelope.get("records"));
        assertEquals(1, records.size());
        assertEquals("flow-1", Resp.string(records.get(0).get("id")));
        assertEquals(3L, records.get(0).get("version"));

        // Count shape (kind = 1).
        bytes.reset();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_FLOW_QUERY_RESULT);
            out.writeByte(1); // count
            out.writeByte(2); // exact
            out.writeByte(0); // current
            out.writeByte(0); // complete
            out.writeByte(0); // none
            long[] usage = {1, 1, 10, 512, 0, 0, 0, 1, 96, 128, 12};
            for (long value : usage) {
                out.writeLong(value);
            }
            out.writeLong(42L);
        }
        Map<String, Object> countEnv =
                Resp.map(
                        NativeCompactResponseCodec.decode(
                                        "flow_query_result_v1", bytes.toByteArray())
                                .value());
        Map<String, Object> result = Resp.map(countEnv.get("result"));
        assertEquals("count", result.get("kind"));
        assertEquals(42L, result.get("value"));
    }

    @Test
    void rejectsCompactFlowQueryResultWithBadBitmap() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_FLOW_QUERY_RESULT);
            out.writeByte(0);
            out.writeByte(0);
            out.writeByte(0);
            out.writeByte(0);
            out.writeByte(1);
            long[] usage = {1, 1, 1, 64, 1, 0, 0, 1, 96, 128, 12};
            for (long value : usage) {
                out.writeLong(value);
            }
            out.writeByte(0);
            out.writeInt(-1);
            out.writeInt(1);
            out.writeInt(1 << 25);
        }
        assertThrows(
                NativeProtocolException.class,
                () ->
                        NativeCompactResponseCodec.decode(
                                "flow_query_result_v1", bytes.toByteArray()));
    }

    @Test
    void decodesCompactClaimJobsAcrossAllFourLayouts() throws Exception {
        for (NativeCompactClaimLayout layout : NativeCompactClaimLayout.values()) {
            assertCompactClaimLayout(layout);
        }
    }

    private static void assertCompactClaimLayout(NativeCompactClaimLayout layout) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_CLAIM_JOBS);
            out.writeInt(1);
            writeCompactJob(out, "job-1", "p1", "tok-1", 9L, "step1", Map.of("k", "v"), layout);
        }
        NativeResponseCodec.Response response =
                NativeCompactResponseCodec.decode(
                        "flow_claim_jobs_v1", bytes.toByteArray(), layout);
        List<ClaimedItem> items = Resp.claimedItems(response.value());
        assertEquals(1, items.size());
        ClaimedItem item = items.get(0);
        assertEquals("job-1", item.id());
        assertEquals("p1", item.partitionKey());
        assertEquals("tok-1", item.leaseToken());
        assertEquals(9L, item.fencingToken());
        if (layout.includesState()) {
            assertEquals("step1", item.runState());
        } else {
            assertNull(item.runState());
        }
        if (layout.includesAttributes()) {
            assertEquals("v", Resp.string(item.attributes().get("k")));
        } else {
            assertTrue(item.attributes().isEmpty());
        }
    }

    @Test
    void decodesCompactCompleteAndClaimPayloads() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_COMPLETE_AND_CLAIM);
            out.writeByte(0x01); // COMPLETE_ITEMS
            out.writeInt(2);
            out.writeByte(0x00); // ok
            out.writeByte(0x01); // err
            writeBin(out, "ERR stale lease");
            out.writeByte(0x00); // CLAIM_OK
            out.writeInt(1);
            writeCompactJob(
                    out,
                    "next-1",
                    "p1",
                    "tok-2",
                    2L,
                    null,
                    Map.of(),
                    NativeCompactClaimLayout.JOBS);
        }
        NativeCompactFlowCodec.DecodedCompleteAndClaim decoded =
                NativeCompactFlowCodec.decodeCompleteAndClaim(
                        bytes.toByteArray(), NativeCompactClaimLayout.JOBS);
        assertEquals(1, decoded.completedCount());
        assertEquals(1, decoded.itemErrors().size());
        assertEquals(1, decoded.itemErrors().get(0).index());
        assertEquals("ERR stale lease", decoded.itemErrors().get(0).message());
        assertNull(decoded.completeError());
        assertNull(decoded.claimError());
        assertEquals(1, decoded.claimed().size());
        assertEquals("next-1", decoded.claimed().get(0).id());

        // Server half errors on both halves.
        bytes.reset();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_COMPLETE_AND_CLAIM);
            out.writeByte(0x02); // COMPLETE_ERROR
            out.writeShort(NativeProtocol.STATUS_ERROR);
            writeBin(out, "ERR bad complete");
            out.writeByte(0x01); // CLAIM_ERROR
            out.writeShort(NativeProtocol.STATUS_BUSY);
            writeBin(out, "ERR busy");
        }
        NativeCompactFlowCodec.DecodedCompleteAndClaim errors =
                NativeCompactFlowCodec.decodeCompleteAndClaim(
                        bytes.toByteArray(), NativeCompactClaimLayout.JOBS);
        assertEquals(NativeProtocol.STATUS_ERROR, errors.completeError().status());
        assertEquals(NativeProtocol.STATUS_BUSY, errors.claimError().status());
    }

    @Test
    void decodesCompactPushBatchPayloads() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_PUSH_BATCH);
            out.writeLong(77L);
            out.writeByte(0x00); // jobs
            out.writeInt(1);
            writeCompactJob(
                    out,
                    "push-1",
                    "p2",
                    "tok-p",
                    4L,
                    "s2",
                    Map.of("env", "prod"),
                    NativeCompactClaimLayout.JOBS_STATE_ATTRIBUTES);
        }
        assertEquals(77L, NativeCompactFlowCodec.peekPushSubscriptionId(bytes.toByteArray()));
        NativeCompactFlowCodec.DecodedPushBatch pushJobs =
                NativeCompactFlowCodec.decodePushBatch(
                        bytes.toByteArray(), NativeCompactClaimLayout.JOBS_STATE_ATTRIBUTES);
        assertEquals(77L, pushJobs.subscriptionId());
        assertNull(pushJobs.terminated());
        assertEquals(1, pushJobs.jobs().size());
        assertEquals("s2", pushJobs.jobs().get(0).runState());
        assertEquals("prod", Resp.string(pushJobs.jobs().get(0).attributes().get("env")));

        bytes.reset();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeShort(NativeProtocol.STATUS_OK);
            out.writeByte(NativeCompactFlowCodec.COMPACT_PUSH_BATCH);
            out.writeLong(77L);
            out.writeByte(0x01); // terminated
            out.writeShort(NativeProtocol.STATUS_REROUTE);
            writeBin(out, "ERR not leader");
        }
        NativeCompactFlowCodec.DecodedPushBatch terminated =
                NativeCompactFlowCodec.decodePushBatch(
                        bytes.toByteArray(), NativeCompactClaimLayout.JOBS);
        assertEquals(NativeProtocol.STATUS_REROUTE, terminated.terminated().status());
        assertEquals("ERR not leader", terminated.terminated().message());
    }

    @Test
    void encodesCompactValueMgetClaimDueAndAdditionalFlowManyOpCodes() {
        byte[] mgetDefault =
                NativeCompactFlowRequestCodec.tryEncodeValueMget(
                        Map.of("refs", List.of("r1", "r2")));
        ByteBuffer buf = ByteBuffer.wrap(mgetDefault).order(ByteOrder.BIG_ENDIAN);
        assertEquals(0x9D, Byte.toUnsignedInt(buf.get()));
        assertEquals(Long.MIN_VALUE, buf.getLong());
        assertEquals(2, buf.getInt());

        ClaimDueOptions claim =
                ClaimDueOptions.builder("wf", "w1")
                        .state("queued")
                        .partitionKeys(List.of("p1", "p2"))
                        .jobOnly(true)
                        .includeState(true)
                        .priority(1L)
                        .blockMs(250L)
                        .build();
        assertTrue(NativeCompactFlowRequestCodec.isCompactClaimEligible(claim));
        byte[] encodedClaim = NativeCompactFlowRequestCodec.encodeClaimDue(claim, 15_000L, 4);
        ByteBuffer cbuf = ByteBuffer.wrap(encodedClaim).order(ByteOrder.BIG_ENDIAN);
        assertEquals(0x91, Byte.toUnsignedInt(cbuf.get()));
        assertEquals("wf", readStr(cbuf));
        assertEquals("queued", readStr(cbuf));
        assertEquals("w1", readStr(cbuf));
        assertEquals(15_000L, cbuf.getLong());
        assertEquals(4L, cbuf.getLong());
        assertEquals(250L, cbuf.getLong());
        assertEquals(1, Byte.toUnsignedInt(cbuf.get())); // default reclaim_expired = true
        assertEquals(25L, cbuf.getLong()); // default reclaim_ratio = 25
        assertEquals(1L, cbuf.getLong());
        assertEquals(
                NativeCompactClaimLayout.JOBS_STATE.wireCode(), Byte.toUnsignedInt(cbuf.get()));
        assertEquals(2, Byte.toUnsignedInt(cbuf.get())); // many partitions
        assertEquals(2, cbuf.getInt());
        assertEquals("p1", readStr(cbuf));
        assertEquals("p2", readStr(cbuf));
        assertFalse(cbuf.hasRemaining());

        // Compact FAIL_MANY, RETRY_MANY (with explicit run_at), CANCEL_MANY.
        FlowManyCommandEncoder.Prepared failPrepared =
                FlowManyCommandEncoder.tryPrepare(
                        "FLOW.FAIL_MANY",
                        List.of("p1", "NOW", 10L, "INDEPENDENT", true, "ITEMS", "f1", "tok", 1L));
        NativeFlowManyCodec.Encoded failEncoded = NativeFlowManyCodec.tryEncode(failPrepared);
        assertEquals(0x92, Byte.toUnsignedInt(failEncoded.payload()[0]));

        FlowManyCommandEncoder.Prepared retryPrepared =
                FlowManyCommandEncoder.tryPrepare(
                        "FLOW.RETRY_MANY",
                        List.of(
                                "p1",
                                "NOW",
                                10L,
                                "RUN_AT",
                                20L,
                                "INDEPENDENT",
                                true,
                                "RETURN",
                                "OK_ON_SUCCESS",
                                "ITEMS",
                                "f1",
                                "tok",
                                1L));
        NativeFlowManyCodec.Encoded retryEncoded = NativeFlowManyCodec.tryEncode(retryPrepared);
        assertEquals(0x98, Byte.toUnsignedInt(retryEncoded.payload()[0]));

        // RETRY_MANY without RUN_AT falls back to typed map so server retry policy computes
        // backoff.
        FlowManyCommandEncoder.Prepared retryNoRunAt =
                FlowManyCommandEncoder.tryPrepare(
                        "FLOW.RETRY_MANY", List.of("p1", "NOW", 10L, "ITEMS", "f1", "tok", 1L));
        assertNull(NativeFlowManyCodec.tryEncode(retryNoRunAt));

        FlowManyCommandEncoder.Prepared cancelPrepared =
                FlowManyCommandEncoder.tryPrepare(
                        "FLOW.CANCEL_MANY", List.of("p1", "NOW", 10L, "ITEMS", "f1", 2L));
        NativeFlowManyCodec.Encoded cancelEncoded = NativeFlowManyCodec.tryEncode(cancelPrepared);
        assertEquals(0x99, Byte.toUnsignedInt(cancelEncoded.payload()[0]));

        // Push credit / unsubscribe exact lengths.
        byte[] credit = NativeCompactFlowRequestCodec.encodePushCredit(9L, 12);
        assertEquals(13, credit.length);
        assertEquals(0xA2, Byte.toUnsignedInt(credit[0]));
        byte[] unsub = NativeCompactFlowRequestCodec.encodePushUnsubscribe(9L);
        assertEquals(9, unsub.length);
        assertEquals(0xA3, Byte.toUnsignedInt(unsub[0]));
        assertArrayEquals(new byte[] {(byte) 0xA3, 0, 0, 0, 0, 0, 0, 0, 9}, unsub);
    }

    private static void writeCompactJob(
            DataOutputStream out,
            String id,
            String partition,
            String lease,
            long fence,
            String runState,
            Map<String, Object> attrs,
            NativeCompactClaimLayout layout)
            throws IOException {
        writeBin(out, id);
        writeBin(out, partition);
        writeBin(out, lease);
        out.writeLong(fence);
        if (layout.includesState()) {
            writeBin(out, runState);
        }
        if (layout.includesAttributes()) {
            out.write(NativeValueCodec.encode(attrs, 4096));
        }
    }

    private static void writeBin(DataOutputStream out, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readStr(ByteBuffer buf) {
        int len = buf.getInt();
        byte[] bytes = new byte[len];
        buf.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
