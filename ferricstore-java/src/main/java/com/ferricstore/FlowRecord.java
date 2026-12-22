package com.ferricstore;

import java.util.Map;

public record FlowRecord(
        String id,
        String type,
        String state,
        String partitionKey,
        Object payload,
        Object error,
        String failureReason,
        Long maxActiveMs,
        String leaseToken,
        long fencingToken,
        long version,
        String parentFlowId,
        String rootFlowId,
        String correlationId,
        Map<String, Object> values,
        Map<String, Object> valueRefs,
        Map<String, Object> attributes,
        Map<String, Object> stateMeta,
        Map<String, Object> raw)
        implements ClaimedFlow {
    public FlowRecord {
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        attributes = ImmutableCopies.map(attributes);
        stateMeta = ImmutableCopies.map(stateMeta);
        raw = ImmutableCopies.map(raw);
    }

    public FlowRecord(
            String id,
            String type,
            String state,
            String partitionKey,
            Object payload,
            Object error,
            String failureReason,
            Long maxActiveMs,
            String leaseToken,
            long fencingToken,
            long version,
            String parentFlowId,
            String rootFlowId,
            String correlationId,
            Map<String, Object> values,
            Map<String, Object> valueRefs,
            Map<String, Object> raw) {
        this(
                id,
                type,
                state,
                partitionKey,
                payload,
                error,
                failureReason,
                maxActiveMs,
                leaseToken,
                fencingToken,
                version,
                parentFlowId,
                rootFlowId,
                correlationId,
                values,
                valueRefs,
                Map.of(),
                Map.of(),
                raw);
    }

    public FlowRecord(
            String id,
            String type,
            String state,
            String partitionKey,
            Object payload,
            String leaseToken,
            long fencingToken,
            long version,
            String parentFlowId,
            String rootFlowId,
            String correlationId,
            Map<String, Object> values,
            Map<String, Object> valueRefs,
            Map<String, Object> raw) {
        this(
                id,
                type,
                state,
                partitionKey,
                payload,
                null,
                null,
                null,
                leaseToken,
                fencingToken,
                version,
                parentFlowId,
                rootFlowId,
                correlationId,
                values,
                valueRefs,
                Map.of(),
                Map.of(),
                raw);
    }

    public <T> T payloadAs(Class<T> type) {
        return type.cast(payload);
    }

    /**
     * Where the payload is, for {@link FerricStoreClient#valueMGet(java.util.List, Long)}. Reads
     * report it beside a payload too large to return inline; {@code null} when the read did not.
     */
    public String payloadRef() {
        return Resp.optionalString(raw.get("payload_ref"));
    }

    /** How often the Flow was handed back with no attempt spent. */
    public long releases() {
        return raw.get("releases") instanceof Number count ? count.longValue() : 0;
    }

    /** The payload's size in bytes, or {@code null} when the read did not report it. */
    public Long payloadSize() {
        return raw.get("payload_size") instanceof Number size ? size.longValue() : null;
    }

    /**
     * Whether the payload exceeded the read's inline limit (64 KiB, or the read's payload limit)
     * and the record names it by {@link #payloadRef()} instead. Claims and {@code startAndClaim}
     * fill such payloads themselves unless the caller set {@code payloadMaxBytes}.
     */
    public boolean payloadOmitted() {
        Object omitted = raw.get("payload_omitted");
        if (omitted instanceof Boolean flag) {
            return flag;
        }
        if (omitted instanceof Number number) {
            return number.longValue() != 0;
        }
        return "true".equals(Resp.optionalString(omitted));
    }

    /** This record with {@code payload} in place of its own. */
    public FlowRecord withPayload(Object payload) {
        return new FlowRecord(
                id,
                type,
                state,
                partitionKey,
                payload,
                error,
                failureReason,
                maxActiveMs,
                leaseToken,
                fencingToken,
                version,
                parentFlowId,
                rootFlowId,
                correlationId,
                values,
                valueRefs,
                attributes,
                stateMeta,
                raw);
    }

    /** Returns the logical workflow state for an actively claimed flow. */
    @Override
    public String runState() {
        Object value = raw.get("run_state");
        if (value instanceof byte[] bytes) {
            return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
        }
        return value == null ? null : String.valueOf(value);
    }
}
