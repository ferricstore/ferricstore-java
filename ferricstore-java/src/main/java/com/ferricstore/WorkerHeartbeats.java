package com.ferricstore;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Validation, wire encoding, response decoding, and error mapping for ADR-067 worker commands. */
final class WorkerHeartbeats {
    private WorkerHeartbeats() {}

    static void requireName(String value, String field) {
        FlowValidation.requireText(value, field);
        if (value.getBytes(StandardCharsets.UTF_8).length > WorkerHeartbeatOptions.MAX_NAME_BYTES) {
            throw new IllegalArgumentException(
                    field + " cannot exceed " + WorkerHeartbeatOptions.MAX_NAME_BYTES + " bytes");
        }
    }

    static List<String> requirePartitionKeys(List<String> values) {
        if (values == null) {
            throw new IllegalArgumentException("partitionKeys must not be empty");
        }
        List<String> copy = ImmutableCopies.list(values);
        if (copy.isEmpty()) {
            throw new IllegalArgumentException("partitionKeys must not be empty");
        }
        if (copy.size() > WorkerHeartbeatOptions.MAX_PARTITIONS) {
            throw new IllegalArgumentException(
                    "partitionKeys cannot exceed "
                            + WorkerHeartbeatOptions.MAX_PARTITIONS
                            + " items");
        }
        for (String partition : copy) {
            if (partition.isEmpty()) {
                throw new IllegalArgumentException("partitionKeys item must not be empty");
            }
            if (partition.getBytes(StandardCharsets.UTF_8).length
                    > WorkerHeartbeatOptions.MAX_NAME_BYTES) {
                throw new IllegalArgumentException(
                        "partitionKeys values cannot exceed "
                                + WorkerHeartbeatOptions.MAX_NAME_BYTES
                                + " bytes");
            }
        }
        return copy;
    }

    static void requireOptionalTtlMs(Long ttlMs) {
        if (ttlMs != null
                && (ttlMs < WorkerHeartbeatOptions.MIN_TTL_MS
                        || ttlMs > WorkerHeartbeatOptions.MAX_TTL_MS)) {
            throw new IllegalArgumentException(
                    "ttlMs must be between "
                            + WorkerHeartbeatOptions.MIN_TTL_MS
                            + " and "
                            + WorkerHeartbeatOptions.MAX_TTL_MS);
        }
    }

    static void requireOptionalLimit(Integer limit) {
        if (limit != null && (limit < 1 || limit > ListWorkersOptions.MAX_LIMIT)) {
            throw new IllegalArgumentException(
                    "limit must be between 1 and " + ListWorkersOptions.MAX_LIMIT);
        }
    }

    static List<Object> heartbeatCommand(WorkerHeartbeatOptions options) {
        Objects.requireNonNull(options, "options");
        List<Object> cmd = new ArrayList<>(6 + options.partitionKeys().size());
        cmd.add("FLOW.WORKER_HEARTBEAT");
        cmd.add(options.pool());
        cmd.add(options.worker());
        if (options.ttlMs() != null) {
            cmd.add("TTL");
            cmd.add(options.ttlMs());
        }
        cmd.add("PARTITIONS");
        cmd.add(options.partitionKeys().size());
        cmd.addAll(options.partitionKeys());
        return cmd;
    }

    static List<Object> leaveCommand(String pool, String worker) {
        requireName(pool, "pool");
        requireName(worker, "worker");
        return List.of("FLOW.WORKER_LEAVE", pool, worker);
    }

    static List<Object> listCommand(ListWorkersOptions options) {
        Objects.requireNonNull(options, "options");
        if (options.limit() == null) {
            return List.of("FLOW.WORKERS", options.pool());
        }
        return List.of("FLOW.WORKERS", options.pool(), "LIMIT", options.limit());
    }

    static WorkerHeartbeatResult parseHeartbeat(Object raw) {
        Map<String, Object> map = Resp.map(raw);
        List<String> assigned = stringList(map.get("assigned_partitions"));
        long epoch = Resp.number(map.get("epoch"));
        boolean settling = booleanField(map.get("settling"));
        long workers = Resp.number(map.get("workers"));
        return new WorkerHeartbeatResult(assigned, epoch, settling, workers);
    }

    static WorkerPoolList parseList(Object raw) {
        Map<String, Object> map = Resp.map(raw);
        long count = Resp.number(map.get("count"));
        long epoch = Resp.number(map.get("epoch"));
        boolean settling = booleanField(map.get("settling"));
        List<Object> rawWorkers = Resp.list(map.get("workers"));
        List<PoolWorkerInfo> workers = new ArrayList<>(rawWorkers.size());
        for (Object item : rawWorkers) {
            Map<String, Object> entry = Resp.map(item);
            workers.add(
                    new PoolWorkerInfo(
                            Resp.string(entry.get("worker")),
                            Resp.number(entry.get("expires_in_ms")),
                            Resp.number(entry.get("assigned"))));
        }
        return new WorkerPoolList(count, epoch, settling, workers);
    }

    static List<String> sliceAssignedPartitions(List<String> assigned, List<String> preferStates) {
        if (assigned == null || assigned.isEmpty()) {
            return List.of();
        }
        int stateCount = preferStates == null ? 0 : preferStates.size();
        int maxPartitions =
                Math.min(
                        ClaimPreference.MAX_PREFER_PARTITIONS,
                        ClaimPreference.MAX_PREFER_COMBINATIONS / Math.max(1, stateCount));
        if (assigned.size() <= maxPartitions) {
            return assigned;
        }
        return List.copyOf(assigned.subList(0, maxPartitions));
    }

    static FerricStoreException translateError(String command, FerricStoreException error) {
        if (error instanceof WorkerHeartbeatUnsupportedException) {
            return error;
        }
        String message = error.getMessage();
        String lower = message == null ? "" : message.toLowerCase(Locale.ROOT);
        if (lower.contains("unknown command")
                || lower.contains("unsupported_command")
                || lower.contains("unknown opcode")
                || lower.contains("unsupported command")) {
            return new WorkerHeartbeatUnsupportedException(
                    "FerricStore server does not support "
                            + command
                            + "; requires ferricstore2 0.2.18 or newer: "
                            + message,
                    error);
        }
        return error;
    }

    private static List<String> stringList(Object raw) {
        if (raw == null) {
            return List.of();
        }
        if (!(raw instanceof List<?> items)) {
            throw new FerricStoreException(
                    "expected partition list, got " + raw.getClass().getSimpleName());
        }
        List<String> values = new ArrayList<>(items.size());
        for (Object item : items) {
            values.add(Resp.string(item));
        }
        return List.copyOf(values);
    }

    private static boolean booleanField(Object value) {
        if (value instanceof Boolean flag) {
            return flag;
        }
        if (value instanceof Number number) {
            return number.longValue() != 0L;
        }
        return "true".equalsIgnoreCase(Resp.string(value));
    }
}
