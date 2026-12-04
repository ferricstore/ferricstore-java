package com.ferricstore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * Fills the payloads a claim left out because they exceed the inline limit (64 KiB), reading them
 * by reference in one {@code FLOW.VALUE.MGET} with {@code MAX_BYTES} at the largest size: a server
 * may otherwise apply its inline limit there too. A claim that declined payloads or capped them
 * with {@code payloadMaxBytes} keeps the omission.
 */
final class OmittedPayloads {
    private OmittedPayloads() {}

    /** The read to send for {@code records}, or {@code null} when none was left out. */
    static List<Object> read(List<FlowRecord> records, ClaimDueOptions options) {
        if (Boolean.FALSE.equals(options.payload()) || options.payloadMaxBytes() != null) {
            return null;
        }
        List<Object> command = new ArrayList<>();
        command.add("FLOW.VALUE.MGET");
        long largest = 0;
        for (FlowRecord record : records) {
            if (omitted(record)) {
                command.add(record.payloadRef());
                Long size = record.payloadSize();
                largest = Math.max(largest, size == null ? 0 : size);
            }
        }
        if (command.size() == 1) {
            return null;
        }
        if (largest > 0) {
            command.add("MAX_BYTES");
            command.add(largest);
        }
        return command;
    }

    /** {@code records} with the payloads {@code response} read for those left out. */
    static List<FlowRecord> fill(List<FlowRecord> records, Object response, Codec codec) {
        List<Object> values = Resp.list(response);
        List<FlowRecord> filled = new ArrayList<>(records.size());
        int next = 0;
        for (FlowRecord record : records) {
            if (omitted(record) && next < values.size()) {
                Object value = values.get(next++);
                filled.add(
                        value instanceof byte[] bytes
                                ? record.withPayload(codec.decode(bytes))
                                : record);
            } else {
                filled.add(record);
            }
        }
        return Collections.unmodifiableList(filled);
    }

    static List<FlowRecord> hydrate(
            List<FlowRecord> records,
            ClaimDueOptions options,
            Codec codec,
            Function<List<Object>, Object> command) {
        List<Object> read = read(records, options);
        return read == null ? records : fill(records, command.apply(read), codec);
    }

    static CompletableFuture<List<FlowRecord>> hydrateAsync(
            List<FlowRecord> records,
            ClaimDueOptions options,
            Codec codec,
            Function<List<Object>, CompletableFuture<Object>> command) {
        List<Object> read = read(records, options);
        return read == null
                ? CompletableFuture.completedFuture(records)
                : command.apply(read).thenApply(response -> fill(records, response, codec));
    }

    private static boolean omitted(FlowRecord record) {
        return record.payloadOmitted() && record.payload() == null && record.payloadRef() != null;
    }
}
