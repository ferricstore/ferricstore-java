package com.ferricstore;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Decodes compact native Flow response codecs declared by HELLO:
 *
 * <ul>
 *   <li>{@code flow_record_v1} ({@code 0x84}, opcode {@code 0x0202})
 *   <li>{@code flow_query_result_v1} ({@code 0xA0}, opcode {@code 0x0231})
 *   <li>{@code flow_claim_jobs_v1} ({@code 0x80}, opcode {@code 0x0203})
 *   <li>{@code flow_complete_and_claim_v1} ({@code 0x8A}, opcode {@code 0x025C})
 *   <li>{@code flow_push_batch_v1} ({@code 0x8B}, opcode {@code 0x0260})
 * </ul>
 */
final class NativeCompactFlowCodec {
    static final int COMPACT_CLAIM_JOBS = 0x80;
    static final int COMPACT_FLOW_RECORD = 0x84;
    static final int COMPACT_COMPLETE_AND_CLAIM = 0x8A;
    static final int COMPACT_PUSH_BATCH = 0x8B;
    static final int COMPACT_FLOW_QUERY_RESULT = 0xA0;

    private static final int MAX_COLLECTION_ITEMS = 1_000_000;
    private static final int MAX_QUERY_RECORDS = 100;
    private static final int MIN_CURSOR_BYTES = 16;
    private static final int MAX_CURSOR_BYTES = 4_096;
    private static final long NULL_U32 = 0xFFFF_FFFFL;
    private static final int QUERY_BITMAP_MASK = (1 << 20) - 1;

    private static final int COMPLETE_ALL_OK = 0x00;
    private static final int COMPLETE_ITEMS = 0x01;
    private static final int COMPLETE_ERROR = 0x02;
    private static final int ITEM_OK = 0x00;
    private static final int ITEM_ERROR = 0x01;
    private static final int CLAIM_OK = 0x00;
    private static final int CLAIM_ERROR = 0x01;

    private static final int PUSH_KIND_JOBS = 0x00;
    private static final int PUSH_KIND_TERMINATED = 0x01;

    private static final String[] FLOW_RECORD_FIELDS = {
        null,
        "id",
        "type",
        "state",
        "version",
        "priority",
        "partition_key",
        "payload_ref",
        "result_ref",
        "error_ref",
        "payload",
        "result",
        "error",
        "created_at_ms",
        "updated_at_ms",
        "next_run_at_ms",
        "lease_deadline_ms",
        "lease_owner",
        "lease_token",
        "fencing_token",
        "attempts",
        "history_max_events",
        "history_hot_max_events",
        "child_groups",
        "parent_flow_id",
        "parent_partition_key",
        "root_flow_id",
        "correlation_id",
        "terminal_retention_until_ms",
        "ttl_ms",
        "retention_ttl_ms",
        "run_state",
        "value_refs",
        "values",
        "payload_omitted",
        "payload_size",
        "result_omitted",
        "result_size",
        "error_omitted",
        "error_size",
        "max_attempts",
        "attributes"
    };

    private static final String[] QUERY_RECORD_FIELDS = {
        "id",
        "type",
        "state",
        "version",
        "priority",
        "partition_key",
        "created_at_ms",
        "updated_at_ms",
        "next_run_at_ms",
        "lease_deadline_ms",
        "attempts",
        "run_state",
        "max_active_ms",
        "parent_flow_id",
        "root_flow_id",
        "correlation_id",
        "attributes",
        "state_meta",
        "event_id",
        "fields"
    };

    private static final String[] QUERY_USAGE_KEYS = {
        "range_seeks",
        "range_pages",
        "scanned_entries",
        "scanned_bytes",
        "hydrated_records",
        "residual_checks",
        "duplicate_entries",
        "result_records",
        "response_bytes",
        "memory_high_water_bytes",
        "wall_time_us"
    };

    private static final String[] QUERY_EXACTNESS = {
        "authoritative", "projected_exact", "exact", "not_applicable"
    };

    private static final String[] QUERY_FRESHNESS = {
        "current", "projection_watermark", "not_applicable"
    };

    private static final String[] QUERY_COVERAGE = {"complete", "unavailable"};

    private static final String[] QUERY_PAGINATION = {
        "none", "complete", "authenticated_seek", "live_seek"
    };

    private NativeCompactFlowCodec() {}

    static Map<String, Object> decodeFlowRecord(byte[] body, String codec) {
        ByteBuffer input = startAtPayload(body, COMPACT_FLOW_RECORD, codec);
        int count = readBoundedCount(input, 2, codec);
        NativeValueCodec.DecodeBudget budget = NativeValueCodec.newBudget();
        budget.consume(count);
        Map<String, Object> record = new LinkedHashMap<>();
        for (int index = 0; index < count; index++) {
            require(input, 1, codec);
            int fieldId = Byte.toUnsignedInt(input.get());
            String name;
            if (fieldId == 0) {
                byte[] keyBytes = readBinary(input, codec);
                if (keyBytes.length == 0) {
                    throw malformed(codec);
                }
                name = NativeValueCodec.decodeUtf8(keyBytes, "compact Flow record field name");
            } else if (fieldId < FLOW_RECORD_FIELDS.length) {
                name = FLOW_RECORD_FIELDS[fieldId];
            } else {
                throw malformed(codec);
            }
            if (record.containsKey(name)) {
                throw malformed(codec);
            }
            record.put(name, NativeValueCodec.readValue(input, budget));
        }
        requireFullyConsumed(input, codec);
        return Collections.unmodifiableMap(record);
    }

    static Map<String, Object> decodeFlowQueryResult(byte[] body, String codec) {
        ByteBuffer input = startAtPayload(body, COMPACT_FLOW_QUERY_RESULT, codec);
        require(input, 1 + 4 + QUERY_USAGE_KEYS.length * Long.BYTES, codec);
        int kind = Byte.toUnsignedInt(input.get());
        Map<String, Object> quality = decodeQueryQuality(input, codec);
        long[] usageValues = new long[QUERY_USAGE_KEYS.length];
        Map<String, Object> usage = new LinkedHashMap<>();
        for (int index = 0; index < QUERY_USAGE_KEYS.length; index++) {
            long value = readNonNegativeU64(input, codec);
            usageValues[index] = value;
            usage.put(QUERY_USAGE_KEYS[index], value);
        }
        validateQueryUsage(usageValues, codec);

        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("version", "ferric.flow.query.result/v1");
        if (kind == 0) {
            Map<String, Object> page = decodeQueryPage(input, codec);
            int count = readBoundedCount(input, Integer.BYTES, codec);
            if (count > MAX_QUERY_RECORDS || usageValues[7] != count || count > usageValues[2]) {
                throw malformed(codec);
            }
            List<Object> records = decodeQueryRecords(input, count, codec);
            envelope.put("records", records);
            envelope.put("page", page);
        } else if (kind == 1) {
            if (usageValues[7] != 1L) {
                throw malformed(codec);
            }
            long value = readNonNegativeU64(input, codec);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("kind", "count");
            result.put("value", value);
            envelope.put("result", Collections.unmodifiableMap(result));
        } else {
            throw malformed(codec);
        }
        envelope.put("quality", quality);
        envelope.put("usage", Collections.unmodifiableMap(usage));
        requireFullyConsumed(input, codec);
        return Collections.unmodifiableMap(envelope);
    }

    static List<Object> decodeClaimJobsAsLists(
            byte[] body, NativeCompactClaimLayout layout, String codec) {
        ByteBuffer input = startAtPayload(body, COMPACT_CLAIM_JOBS, codec);
        int count = readBoundedCount(input, 20, codec);
        NativeValueCodec.DecodeBudget budget = NativeValueCodec.newBudget();
        budget.consume(count);
        List<Object> jobs = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            jobs.add(readCompactJobAsList(input, layout, budget, codec));
        }
        requireFullyConsumed(input, codec);
        return Collections.unmodifiableList(jobs);
    }

    static DecodedCompleteAndClaim decodeCompleteAndClaim(
            byte[] body, NativeCompactClaimLayout layout) {
        String codec = "flow_complete_and_claim_v1";
        ByteBuffer input = startAtPayload(body, COMPACT_COMPLETE_AND_CLAIM, codec);
        require(input, 1, codec);
        int completeKind = Byte.toUnsignedInt(input.get());
        int completedCount = 0;
        List<ItemError> itemErrors = List.of();
        ServerHalfError completeError = null;
        if (completeKind == COMPLETE_ALL_OK) {
            completedCount = readUnsignedCount(input, codec);
        } else if (completeKind == COMPLETE_ITEMS) {
            int count = readBoundedCount(input, 1, codec);
            List<ItemError> failures = new ArrayList<>();
            int okCount = 0;
            for (int index = 0; index < count; index++) {
                require(input, 1, codec);
                int status = Byte.toUnsignedInt(input.get());
                if (status == ITEM_OK) {
                    okCount++;
                } else if (status == ITEM_ERROR) {
                    String message = readUtf8(input, codec);
                    failures.add(new ItemError(index, message));
                } else {
                    throw malformed(codec);
                }
            }
            completedCount = okCount;
            itemErrors = Collections.unmodifiableList(failures);
        } else if (completeKind == COMPLETE_ERROR) {
            require(input, Short.BYTES, codec);
            int status = Short.toUnsignedInt(input.getShort());
            String message = readUtf8(input, codec);
            completeError = new ServerHalfError(status, message);
        } else {
            throw malformed(codec);
        }

        require(input, 1, codec);
        int claimKind = Byte.toUnsignedInt(input.get());
        List<ClaimedItem> claimed = List.of();
        ServerHalfError claimError = null;
        if (claimKind == CLAIM_OK) {
            int count = readBoundedCount(input, 20, codec);
            NativeValueCodec.DecodeBudget budget = NativeValueCodec.newBudget();
            budget.consume(count);
            List<ClaimedItem> jobs = new ArrayList<>(count);
            for (int index = 0; index < count; index++) {
                jobs.add(readCompactJob(input, layout, budget, codec));
            }
            claimed = Collections.unmodifiableList(jobs);
        } else if (claimKind == CLAIM_ERROR) {
            require(input, Short.BYTES, codec);
            int status = Short.toUnsignedInt(input.getShort());
            String message = readUtf8(input, codec);
            claimError = new ServerHalfError(status, message);
        } else {
            throw malformed(codec);
        }
        requireFullyConsumed(input, codec);
        return new DecodedCompleteAndClaim(
                completedCount, itemErrors, completeError, claimed, claimError);
    }

    static long peekPushSubscriptionId(byte[] body) {
        String codec = "flow_push_batch_v1";
        ByteBuffer input = startAtPayload(body, COMPACT_PUSH_BATCH, codec);
        require(input, Long.BYTES + 1, codec);
        return input.getLong();
    }

    static DecodedPushBatch decodePushBatch(byte[] body, NativeCompactClaimLayout layout) {
        String codec = "flow_push_batch_v1";
        ByteBuffer input = startAtPayload(body, COMPACT_PUSH_BATCH, codec);
        require(input, Long.BYTES + 1, codec);
        long subscriptionId = input.getLong();
        int kind = Byte.toUnsignedInt(input.get());
        if (kind == PUSH_KIND_JOBS) {
            int count = readBoundedCount(input, 20, codec);
            NativeValueCodec.DecodeBudget budget = NativeValueCodec.newBudget();
            budget.consume(count);
            List<ClaimedItem> jobs = new ArrayList<>(count);
            for (int index = 0; index < count; index++) {
                jobs.add(readCompactJob(input, layout, budget, codec));
            }
            requireFullyConsumed(input, codec);
            return new DecodedPushBatch(subscriptionId, Collections.unmodifiableList(jobs), null);
        }
        if (kind == PUSH_KIND_TERMINATED) {
            require(input, Short.BYTES, codec);
            int status = Short.toUnsignedInt(input.getShort());
            String message = readUtf8(input, codec);
            requireFullyConsumed(input, codec);
            return new DecodedPushBatch(
                    subscriptionId, List.of(), new ServerHalfError(status, message));
        }
        throw malformed(codec);
    }

    private static Map<String, Object> decodeQueryQuality(ByteBuffer input, String codec) {
        String exactness = codeName(QUERY_EXACTNESS, Byte.toUnsignedInt(input.get()), codec);
        String freshness = codeName(QUERY_FRESHNESS, Byte.toUnsignedInt(input.get()), codec);
        String coverage = codeName(QUERY_COVERAGE, Byte.toUnsignedInt(input.get()), codec);
        String pagination = codeName(QUERY_PAGINATION, Byte.toUnsignedInt(input.get()), codec);
        Map<String, Object> quality = new LinkedHashMap<>();
        quality.put("exactness", exactness);
        quality.put("freshness", freshness);
        quality.put("coverage", coverage);
        quality.put("pagination", pagination);
        return Collections.unmodifiableMap(quality);
    }

    private static void validateQueryUsage(long[] usage, String codec) {
        long rangeSeeks = usage[0];
        long rangePages = usage[1];
        long scanned = usage[2];
        long hydrated = usage[4];
        long residual = usage[5];
        long duplicate = usage[6];
        long maxPages =
                scanned <= Long.MAX_VALUE - rangeSeeks ? scanned + rangeSeeks : Long.MAX_VALUE;
        long maxResidual = scanned <= Long.MAX_VALUE / 12L ? scanned * 12L : Long.MAX_VALUE;
        if (hydrated > scanned
                || duplicate > scanned
                || rangePages > maxPages
                || residual > maxResidual) {
            throw malformed(codec);
        }
    }

    private static Map<String, Object> decodeQueryPage(ByteBuffer input, String codec) {
        require(input, 1 + Integer.BYTES, codec);
        int hasMoreFlag = Byte.toUnsignedInt(input.get());
        long cursorLength = readUnsignedInt(input, codec);
        Map<String, Object> page = new LinkedHashMap<>();
        if (hasMoreFlag == 0) {
            if (cursorLength != NULL_U32) {
                throw malformed(codec);
            }
            page.put("has_more", false);
            page.put("cursor", null);
            return Collections.unmodifiableMap(page);
        }
        if (hasMoreFlag == 1) {
            if (cursorLength < MIN_CURSOR_BYTES
                    || cursorLength > MAX_CURSOR_BYTES
                    || cursorLength > input.remaining()) {
                throw malformed(codec);
            }
            byte[] cursorBytes = new byte[(int) cursorLength];
            input.get(cursorBytes);
            String cursor = NativeValueCodec.decodeUtf8(cursorBytes, "compact Flow query cursor");
            if (!cursor.startsWith("fqc1_")) {
                throw malformed(codec);
            }
            page.put("has_more", true);
            page.put("cursor", cursorBytes);
            return Collections.unmodifiableMap(page);
        }
        throw malformed(codec);
    }

    @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
    private static List<Object> decodeQueryRecords(ByteBuffer input, int count, String codec) {
        NativeValueCodec.DecodeBudget budget = NativeValueCodec.newBudget();
        budget.consume(count);
        List<Object> records = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            require(input, Integer.BYTES, codec);
            int bitmap = input.getInt();
            if ((bitmap & ~QUERY_BITMAP_MASK) != 0) {
                throw malformed(codec);
            }
            Map<String, Object> record = new LinkedHashMap<>();
            for (int bit = 0; bit < QUERY_RECORD_FIELDS.length; bit++) {
                if ((bitmap & (1 << bit)) != 0) {
                    record.put(QUERY_RECORD_FIELDS[bit], NativeValueCodec.readValue(input, budget));
                }
            }
            records.add(Collections.unmodifiableMap(record));
        }
        return Collections.unmodifiableList(records);
    }

    private static List<Object> readCompactJobAsList(
            ByteBuffer input,
            NativeCompactClaimLayout layout,
            NativeValueCodec.DecodeBudget budget,
            String codec) {
        byte[] id = readBinary(input, codec);
        byte[] partition = readBinary(input, codec);
        byte[] leaseToken = readBinary(input, codec);
        require(input, Long.BYTES, codec);
        long fencingToken = input.getLong();
        List<Object> fields = new ArrayList<>(6);
        fields.add(id);
        fields.add(partition);
        fields.add(leaseToken);
        fields.add(fencingToken);
        if (layout.includesState()) {
            fields.add(readBinary(input, codec));
        }
        if (layout.includesAttributes()) {
            fields.add(NativeValueCodec.readValue(input, budget));
        }
        return Collections.unmodifiableList(fields);
    }

    private static ClaimedItem readCompactJob(
            ByteBuffer input,
            NativeCompactClaimLayout layout,
            NativeValueCodec.DecodeBudget budget,
            String codec) {
        String id = readUtf8(input, codec);
        String partition = readUtf8(input, codec);
        String leaseToken = readUtf8(input, codec);
        require(input, Long.BYTES, codec);
        long fencingToken = input.getLong();
        String runState = layout.includesState() ? readUtf8(input, codec) : null;
        Map<String, Object> attributes = Map.of();
        if (layout.includesAttributes()) {
            Object raw = NativeValueCodec.readValue(input, budget);
            if (!(raw instanceof Map<?, ?>)) {
                throw malformed(codec);
            }
            attributes = Resp.map(raw);
        }
        return new ClaimedItem(
                id,
                leaseToken,
                fencingToken,
                partition.isEmpty() ? null : partition,
                "",
                "running",
                runState == null || runState.isEmpty() ? null : runState,
                null,
                attributes);
    }

    private static ByteBuffer startAtPayload(byte[] body, int expectedMarker, String codec) {
        if (body == null || body.length < 3) {
            throw malformed(codec);
        }
        int status = (Byte.toUnsignedInt(body[0]) << 8) | Byte.toUnsignedInt(body[1]);
        if (status != NativeProtocol.STATUS_OK) {
            throw malformed(codec);
        }
        ByteBuffer input = ByteBuffer.wrap(body).order(ByteOrder.BIG_ENDIAN);
        input.position(2);
        if (Byte.toUnsignedInt(input.get()) != expectedMarker) {
            throw malformed(codec);
        }
        return input;
    }

    private static String codeName(String[] table, int code, String codec) {
        if (code < 0 || code >= table.length) {
            throw malformed(codec);
        }
        return table[code];
    }

    private static long readNonNegativeU64(ByteBuffer input, String codec) {
        require(input, Long.BYTES, codec);
        long value = input.getLong();
        if (value < 0) {
            throw malformed(codec);
        }
        return value;
    }

    private static int readUnsignedCount(ByteBuffer input, String codec) {
        long count = readUnsignedInt(input, codec);
        if (count > MAX_COLLECTION_ITEMS) {
            throw malformed(codec);
        }
        return (int) count;
    }

    private static int readBoundedCount(ByteBuffer input, int minItemBytes, String codec) {
        long count = readUnsignedInt(input, codec);
        if (count > MAX_COLLECTION_ITEMS || count * minItemBytes > input.remaining()) {
            throw malformed(codec);
        }
        return (int) count;
    }

    private static long readUnsignedInt(ByteBuffer input, String codec) {
        require(input, Integer.BYTES, codec);
        return Integer.toUnsignedLong(input.getInt());
    }

    private static byte[] readBinary(ByteBuffer input, String codec) {
        long length = readUnsignedInt(input, codec);
        if (length > input.remaining()) {
            throw malformed(codec);
        }
        byte[] value = new byte[(int) length];
        input.get(value);
        return value;
    }

    private static String readUtf8(ByteBuffer input, String codec) {
        return new String(readBinary(input, codec), StandardCharsets.UTF_8);
    }

    private static void require(ByteBuffer input, int bytes, String codec) {
        if (bytes < 0 || input.remaining() < bytes) {
            throw malformed(codec);
        }
    }

    private static void requireFullyConsumed(ByteBuffer input, String codec) {
        if (input.hasRemaining()) {
            throw malformed(codec);
        }
    }

    private static NativeProtocolException malformed(String codec) {
        return new NativeProtocolException("malformed native " + codec + " response payload");
    }

    record ItemError(int index, String message) {}

    record ServerHalfError(int status, String message) {}

    record DecodedCompleteAndClaim(
            int completedCount,
            List<ItemError> itemErrors,
            ServerHalfError completeError,
            List<ClaimedItem> claimed,
            ServerHalfError claimError) {}

    record DecodedPushBatch(
            long subscriptionId, List<ClaimedItem> jobs, ServerHalfError terminated) {}
}
