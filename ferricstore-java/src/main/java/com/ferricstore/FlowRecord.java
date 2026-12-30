package com.ferricstore;

import java.util.Map;

/**
 * A Flow as the server keeps it: where it is, who holds it, and what it was given.
 *
 * <p>Which parts are filled depends on how you got it. {@link
 * FerricStoreClient#claimDue(ClaimDueOptions)} brings the payload; {@link
 * FerricStoreClient#get(String, String)} and the lists do not, to stay fast. {@link #raw()} has
 * every field of the answer, also those without a method here, such as {@code attempts} or {@code
 * next_run_at_ms}.
 *
 * <p>See where an order is, and read its payload only when needed:
 *
 * <pre>{@code
 * FlowRecord order = client.get("order-1001", "customer-7");
 * if (order != null && order.state().equals("failed")) {
 *     Object address = client.valueMGet(List.of(order.payloadRef())).get(0);
 *     System.out.println("could not ship to " + address);
 * }
 * }</pre>
 *
 * @param id the Flow's name
 * @param type the kind of work
 * @param state where it is now: a state of yours, {@code running} while a worker holds it, or an
 *     end: {@code completed}, {@code failed}, {@code cancelled}
 * @param partitionKey the partition it is in; one that the server chose starts with {@code
 *     __flow_auto__:}
 * @param payload the input of the work, decoded; {@code null} when the read did not bring it
 * @param error what the last failed try reported; {@code null} when the read did not bring it
 * @param failureReason {@code max_active_ms} when the Flow ran out of time, otherwise usually
 *     {@code null}; only filled together with {@code error}
 * @param maxActiveMs how long the Flow may take from its creation to its end, in milliseconds;
 *     {@code null} for no limit
 * @param leaseToken the token of the present claim, or {@code null} when nobody holds the Flow
 * @param fencingToken goes up with every claim; 0 before the first
 * @param version goes up with every change
 * @param parentFlowId the Flow this one came from, or {@code null}
 * @param rootFlowId the first Flow of the family; its own id when it has no parent
 * @param correlationId your own id for it, or {@code null}
 * @param values the named values the read asked for, decoded
 * @param valueRefs the references of all its named values, by name
 * @param attributes the facts stored with it; text is undecoded {@code byte[]}
 * @param stateMeta facts about its states, by state
 * @param raw every field of the answer; text is undecoded {@code byte[]}
 */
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
    /** Copies the maps, so the record cannot change afterwards. */
    public FlowRecord {
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        attributes = ImmutableCopies.map(attributes);
        stateMeta = ImmutableCopies.map(stateMeta);
        raw = ImmutableCopies.map(raw);
    }

    /**
     * Makes a record without attributes; useful in tests of your own code that looks at failed
     * Flows.
     *
     * <pre>{@code
     * new FlowRecord("order-1001", "ship-order", "failed", "customer-7", null, "no such street",
     *         null, null, null, 3, 7, null, "order-1001", null,
     *         Map.of(), Map.of(), Map.of("attempts", 3L));
     * }</pre>
     *
     * @param id the Flow's name
     * @param type the kind of work
     * @param state where it is now
     * @param partitionKey the partition it is in
     * @param payload the input of the work
     * @param error what the last failed try reported
     * @param failureReason {@code max_active_ms} when the Flow ran out of time
     * @param maxActiveMs how long the Flow may take in all, in milliseconds; {@code null} for no
     *     limit
     * @param leaseToken the token of the present claim
     * @param fencingToken the number of the present claim
     * @param version goes up with every change
     * @param parentFlowId the Flow this one came from
     * @param rootFlowId the first Flow of the family
     * @param correlationId your own id for it
     * @param values named values
     * @param valueRefs references of the named values
     * @param raw every other field, for example {@code attempts}
     */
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

    /**
     * Makes a record without attributes, error and limits; useful in tests of your own code.
     *
     * <pre>{@code
     * new FlowRecord("order-1001", "ship-order", "running", "customer-7",
     *         Map.of("address", "12 Elm Street"), "worker-1:1700000000000:1", 1, 2,
     *         null, "order-1001", null, Map.of(), Map.of(), Map.of("run_state", "queued"));
     * }</pre>
     *
     * @param id the Flow's name
     * @param type the kind of work
     * @param state where it is now
     * @param partitionKey the partition it is in
     * @param payload the input of the work
     * @param leaseToken the token of the present claim
     * @param fencingToken the number of the present claim
     * @param version goes up with every change
     * @param parentFlowId the Flow this one came from
     * @param rootFlowId the first Flow of the family
     * @param correlationId your own id for it
     * @param values named values
     * @param valueRefs references of the named values
     * @param raw every other field, for example {@code run_state}
     */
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

    /**
     * The payload as the class you expect. It is a cast, not a conversion: a client with a plain
     * {@link JsonCodec} decodes an object to a {@link Map}, so ask for {@code Map.class}, or give
     * the codec your class.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(ClaimDueOptions.builder("ship-order", "w1").build())) {
     *     Map<?, ?> input = order.payloadAs(Map.class);
     *     System.out.println("ship to " + input.get("address"));
     * }
     * }</pre>
     *
     * @param <T> the class you expect
     * @param type the class you expect
     * @return the payload; {@code null} when there is none
     * @throws ClassCastException if the payload is something else
     */
    public <T> T payloadAs(Class<T> type) {
        return type.cast(payload);
    }

    /**
     * Where the payload is stored. Give it to {@link FerricStoreClient#valueMGet(List, Long)} when
     * a read did not bring the payload, or brought only its size because it is large.
     *
     * @return the reference, or {@code null} for a Flow without a payload
     */
    public String payloadRef() {
        return Resp.optionalString(raw.get("payload_ref"));
    }

    /**
     * How often the Flow was handed back without counting a failed try. A high number means that
     * the workers take work they cannot do.
     *
     * @return the number; 0 also when the server does not know releases
     */
    public long releases() {
        return raw.get("releases") instanceof Number count ? count.longValue() : 0;
    }

    /**
     * How large the payload is.
     *
     * @return the size in bytes, or {@code null} when the read did not say
     */
    public Long payloadSize() {
        return raw.get("payload_size") instanceof Number size ? size.longValue() : null;
    }

    /**
     * Whether the payload was too large to come with this read. Read it with {@link #payloadRef()}
     * then.
     *
     * <p>{@link FerricStoreClient#claimDue(ClaimDueOptions)} fetches such payloads by itself,
     * unless you set {@link ClaimDueOptions.Builder#payloadMaxBytes(long)}.
     *
     * @return {@code true} if there is a payload that the answer left out because of its size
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

    /**
     * A copy of this record with another payload, for example the one you loaded afterwards.
     *
     * <pre>{@code
     * FlowRecord order = client.get("order-1001", "customer-7");
     * if (order != null && order.payload() == null && order.payloadRef() != null) {
     *     order = order.withPayload(client.valueMGet(List.of(order.payloadRef())).get(0));
     * }
     * }</pre>
     *
     * @param payload the new payload
     * @return the copy; this record stays as it is
     */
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

    /**
     * The state a Flow was claimed from. While a worker holds it, {@link #state()} is {@code
     * running}, and this says which step that is.
     *
     * @return the state, or {@code null} when nobody holds the Flow
     */
    @Override
    public String runState() {
        Object value = raw.get("run_state");
        if (value instanceof byte[] bytes) {
            return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
        }
        return value == null ? null : String.valueOf(value);
    }

    Long leaseDeadlineMs() {
        Object value = raw.get("lease_deadline_ms");
        if (value == null) {
            value = raw.get("lease_expires_at_ms");
        }
        if (value instanceof Number number && number.longValue() > 0L) {
            return number.longValue();
        }
        return null;
    }
}
