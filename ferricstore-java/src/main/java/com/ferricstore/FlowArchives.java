package com.ferricstore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/** Validation, wire encoding, response decoding, pagination, and error mapping for ADR-068. */
final class FlowArchives {
    private static final int MAX_CLASS_LENGTH = 32;

    private FlowArchives() {}

    static void requireArchiveClass(String className) {
        if (className == null || className.isEmpty() || className.length() > MAX_CLASS_LENGTH) {
            throw new IllegalArgumentException(
                    "archive class must be 1 to "
                            + MAX_CLASS_LENGTH
                            + " characters matching [a-z0-9-]");
        }
        if ("none".equals(className)) {
            throw new IllegalArgumentException(
                    "archive class must not be \"none\"; use clearArchive()");
        }
        for (int index = 0; index < className.length(); index++) {
            char ch = className.charAt(index);
            boolean valid = (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-';
            if (!valid) {
                throw new IllegalArgumentException(
                        "archive class must contain only lowercase ASCII letters, digits, or '-'");
            }
        }
    }

    static void requireOptionalPartition(String partitionKey) {
        if (partitionKey != null && partitionKey.isEmpty()) {
            throw new IllegalArgumentException("partitionKey must not be empty");
        }
    }

    static void requireOptionalNonEmpty(String value, String field) {
        if (value != null && value.isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
    }

    static void requireTimeRange(Long fromMs, Long toMs) {
        FlowValidation.requireOptionalNonNegative(fromMs, "fromMs");
        FlowValidation.requireOptionalNonNegative(toMs, "toMs");
        if (fromMs != null && toMs != null && fromMs > toMs) {
            throw new IllegalArgumentException("fromMs must be <= toMs");
        }
    }

    static void requireOptionalHistory(Integer history) {
        if (history != null && (history < 0 || history > ArchiveGetOptions.MAX_HISTORY_EVENTS)) {
            throw new IllegalArgumentException(
                    "history must be between 0 and " + ArchiveGetOptions.MAX_HISTORY_EVENTS);
        }
    }

    static void requireOptionalListLimit(Integer limit) {
        if (limit != null && (limit < 1 || limit > ArchiveListOptions.MAX_LIMIT)) {
            throw new IllegalArgumentException(
                    "limit must be between 1 and " + ArchiveListOptions.MAX_LIMIT);
        }
    }

    static List<Object> statusCommand(ArchiveStatusOptions options) {
        Objects.requireNonNull(options, "options");
        if (options.objects()) {
            return List.of("FLOW.ARCHIVE.STATUS", "OBJECTS", "true");
        }
        return List.of("FLOW.ARCHIVE.STATUS");
    }

    static List<Object> getCommand(ArchiveGetOptions options) {
        Objects.requireNonNull(options, "options");
        List<Object> cmd = new ArrayList<>();
        cmd.add("FLOW.ARCHIVE.GET");
        cmd.add(options.id());
        appendOptional(cmd, "PARTITION", options.partitionKey());
        appendOptional(cmd, "FROM", options.fromMs());
        appendOptional(cmd, "TO", options.toMs());
        appendOptional(cmd, "HISTORY", options.history());
        appendOptional(cmd, "MAXBYTES", options.maxBytes());
        return cmd;
    }

    static List<Object> listCommand(ArchiveListOptions options) {
        Objects.requireNonNull(options, "options");
        List<Object> cmd = new ArrayList<>();
        cmd.add("FLOW.ARCHIVE.LIST");
        cmd.add(options.type());
        appendOptional(cmd, "PARTITION", options.partitionKey());
        appendOptional(cmd, "STATE", options.state());
        appendOptional(cmd, "FROM", options.fromMs());
        appendOptional(cmd, "TO", options.toMs());
        appendOptional(cmd, "LIMIT", options.limit());
        appendOptional(cmd, "CURSOR", options.cursor());
        return cmd;
    }

    static List<Object> restoreCommand(ArchiveRestoreOptions options) {
        Objects.requireNonNull(options, "options");
        List<Object> cmd = new ArrayList<>();
        cmd.add("FLOW.ARCHIVE.RESTORE");
        cmd.add(options.id());
        appendOptional(cmd, "PARTITION", options.partitionKey());
        appendOptional(cmd, "FROM", options.fromMs());
        appendOptional(cmd, "TO", options.toMs());
        appendOptional(cmd, "RETENTION_TTL_MS", options.retentionTtlMs());
        return cmd;
    }

    static List<Object> eraseCommand(ArchiveEraseOptions options) {
        Objects.requireNonNull(options, "options");
        List<Object> cmd = new ArrayList<>();
        cmd.add("FLOW.ARCHIVE.ERASE");
        cmd.add(options.id());
        appendOptional(cmd, "PARTITION", options.partitionKey());
        appendOptional(cmd, "FROM", options.fromMs());
        appendOptional(cmd, "TO", options.toMs());
        return cmd;
    }

    static ArchiveStatus parseStatus(Object raw) {
        Map<String, Object> map = Resp.map(raw);
        boolean configured = booleanField(map.get("configured"));
        String lastError = Resp.optionalString(map.get("last_error"));
        Long lastErrorAtMs = optionalLong(map.get("last_error_at_ms"));
        List<Object> rawClasses = Resp.list(map.get("classes"));
        List<ArchiveClassStatus> classes = new ArrayList<>(rawClasses.size());
        for (Object item : rawClasses) {
            Map<String, Object> cls = Resp.map(item);
            classes.add(
                    new ArchiveClassStatus(
                            Resp.string(cls.get("class")),
                            Resp.number(cls.get("packs")),
                            Resp.number(cls.get("flows")),
                            Resp.number(cls.get("bytes")),
                            Resp.number(cls.get("raw_bytes")),
                            optionalLong(cls.get("finished_from_ms")),
                            optionalLong(cls.get("finished_to_ms")),
                            Resp.number(cls.get("begun")),
                            Resp.number(cls.get("waiting")),
                            Resp.number(cls.get("waiting_bytes")),
                            optionalLong(cls.get("waiting_since_ms")),
                            Resp.number(cls.get("unreadable"))));
        }
        List<String> objects = null;
        if (map.containsKey("objects") && map.get("objects") != null) {
            List<Object> rawObjects = Resp.list(map.get("objects"));
            List<String> parsed = new ArrayList<>(rawObjects.size());
            for (Object item : rawObjects) {
                parsed.add(Resp.string(item));
            }
            objects = List.copyOf(parsed);
        }
        return new ArchiveStatus(configured, classes, lastError, lastErrorAtMs, objects);
    }

    static ArchivedFlow parseOptionalArchivedFlow(Object raw, Codec codec) {
        if (raw == null) {
            return null;
        }
        if (raw instanceof List<?> list && list.isEmpty()) {
            return null;
        }
        if (raw instanceof Map<?, ?> map && map.isEmpty()) {
            return null;
        }
        return parseArchivedFlow(raw, codec);
    }

    static ArchivedFlow parseArchivedFlow(Object raw, Codec codec) {
        Map<String, Object> map = Resp.map(raw);
        FlowRecord flow = Resp.record(map, codec);
        Object decodedResult =
                map.get("result") == null ? null : Resp.decode(codec, map.get("result"));
        Object rawArchive = map.get("archive");
        if (rawArchive == null) {
            throw new FerricStoreException("archived Flow response is missing archive metadata");
        }
        ArchiveLocation location = parseLocation(rawArchive);
        List<Object> history = null;
        if (map.containsKey("history") && map.get("history") != null) {
            history = Resp.list(map.get("history"));
        }
        return new ArchivedFlow(flow, decodedResult, location, history);
    }

    static ArchiveListPage parseListPage(Object raw) {
        Map<String, Object> map = Resp.map(raw);
        List<Object> rawFlows = Resp.list(map.get("flows"));
        List<ArchivedFlowSummary> flows = new ArrayList<>(rawFlows.size());
        for (Object item : rawFlows) {
            Map<String, Object> entry = Resp.map(item);
            flows.add(
                    new ArchivedFlowSummary(
                            Resp.string(entry.get("id")),
                            Resp.string(entry.get("partition_key")),
                            Resp.string(entry.get("type")),
                            Resp.string(entry.get("state")),
                            Resp.number(entry.get("created_at_ms")),
                            Resp.number(entry.get("finished_at_ms")),
                            Resp.number(entry.get("version")),
                            Resp.string(entry.get("class")),
                            Resp.string(entry.get("pack"))));
        }
        String cursor = Resp.optionalString(map.get("cursor"));
        List<UnreadableArchivePack> unreadable = parseUnreadable(map.get("unreadable"));
        return new ArchiveListPage(flows, cursor, unreadable);
    }

    static ArchiveEraseResult parseEraseResult(Object raw) {
        Map<String, Object> map = Resp.map(raw);
        long flows = Resp.number(map.get("flows"));
        long packs = Resp.number(map.get("packs"));
        String node = Resp.optionalString(map.get("node"));
        return new ArchiveEraseResult(flows, packs, node);
    }

    static FlowPolicy parsePolicy(Object raw) {
        Map<String, Object> map = decodePolicyArchiveField(Resp.parseKv(raw));
        String type = Resp.optionalString(map.get("type"));
        String state = Resp.optionalString(map.get("state"));
        long generation = Resp.number(map.get("generation"));
        String archive = Resp.optionalString(map.get("archive"));
        Long maxActiveMs = optionalLong(map.get("max_active_ms"));
        Long maxReleases = optionalLong(map.get("max_releases"));
        return new FlowPolicy(type, state, generation, archive, maxActiveMs, maxReleases, map);
    }

    static Map<String, Object> decodePolicyArchiveField(Map<String, Object> raw) {
        if (!raw.containsKey("archive")) {
            return raw;
        }
        Map<String, Object> copy = new LinkedHashMap<>(raw);
        copy.put("archive", Resp.optionalString(raw.get("archive")));
        return Collections.unmodifiableMap(copy);
    }

    static Object decodePolicyResponseArchive(Object raw) {
        if (raw instanceof Map<?, ?>) {
            return decodePolicyArchiveField(Resp.map(raw));
        }
        return raw;
    }

    static Iterable<ArchivedFlowSummary> iterate(
            ArchiveListOptions options, Function<ArchiveListOptions, ArchiveListPage> fetchPage) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(fetchPage, "fetchPage");
        return () -> new DeduplicatingListIterator(options, fetchPage);
    }

    static FerricStoreException translateArchiveError(
            String command, FerricStoreException error, boolean classifyRestore) {
        if (error instanceof FlowArchiveUnsupportedException
                || error instanceof ArchiveLaterRunUnavailableException) {
            return error;
        }
        String message = error.getMessage();
        String lower = message == null ? "" : message.toLowerCase(Locale.ROOT);
        if (isUnsupportedCommand(lower)) {
            return new FlowArchiveUnsupportedException(
                    "FerricStore server does not support "
                            + command
                            + "; requires ferricstore2 0.2.18 or newer: "
                            + message,
                    error);
        }
        if (classifyRestore && lower.contains("a later flow of the id")) {
            boolean deleted = lower.contains("deleted");
            return new ArchiveLaterRunUnavailableException(message, deleted, error);
        }
        return error;
    }

    static FerricStoreException translatePolicyArchiveError(FerricStoreException error) {
        if (error instanceof FlowArchiveUnsupportedException) {
            return error;
        }
        String message = error.getMessage();
        String lower = message == null ? "" : message.toLowerCase(Locale.ROOT);
        if ((lower.contains("no option") && lower.contains("archive"))
                || (lower.contains("unknown") && lower.contains("archive"))
                || lower.contains("syntax error")) {
            return new FlowArchiveUnsupportedException(
                    "FerricStore server does not support policy ARCHIVE; requires ferricstore2"
                            + " 0.2.18 or newer: "
                            + message,
                    error);
        }
        return error;
    }

    private static boolean isUnsupportedCommand(String lower) {
        return lower.contains("unknown command")
                || lower.contains("unsupported_command")
                || lower.contains("unknown opcode")
                || lower.contains("unsupported command");
    }

    private static ArchiveLocation parseLocation(Object raw) {
        Map<String, Object> map = Resp.map(raw);
        return new ArchiveLocation(
                Resp.string(map.get("class")),
                Resp.string(map.get("pack")),
                parseUnreadable(map.get("unreadable")));
    }

    private static List<UnreadableArchivePack> parseUnreadable(Object raw) {
        List<Object> items = Resp.list(raw);
        if (items.isEmpty()) {
            return List.of();
        }
        List<UnreadableArchivePack> result = new ArrayList<>(items.size());
        for (Object item : items) {
            Map<String, Object> entry = Resp.map(item);
            result.add(
                    new UnreadableArchivePack(
                            Resp.string(entry.get("pack")), Resp.string(entry.get("why"))));
        }
        return List.copyOf(result);
    }

    private static void appendOptional(List<Object> cmd, String name, Object value) {
        if (value != null) {
            cmd.add(name);
            cmd.add(value);
        }
    }

    private static Long optionalLong(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        String text = Resp.string(value);
        if (text.isEmpty()) {
            return null;
        }
        return Resp.number(value);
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

    private static FlowVersionKey versionKey(ArchivedFlowSummary flow) {
        return new FlowVersionKey(flow.partitionKey(), flow.id(), flow.version());
    }

    private record FlowVersionKey(String partitionKey, String id, long version) {}

    private static final class DeduplicatingListIterator implements Iterator<ArchivedFlowSummary> {
        private final Function<ArchiveListOptions, ArchiveListPage> fetchPage;
        private final Set<FlowVersionKey> seen = new HashSet<>();
        private final List<ArchivedFlowSummary> buffer = new ArrayList<>();
        private ArchiveListOptions nextOptions;
        private int bufferIndex;
        private boolean exhausted;

        private DeduplicatingListIterator(
                ArchiveListOptions initialOptions,
                Function<ArchiveListOptions, ArchiveListPage> fetchPage) {
            this.nextOptions = initialOptions;
            this.fetchPage = fetchPage;
        }

        @Override
        public boolean hasNext() {
            while (bufferIndex >= buffer.size()) {
                if (exhausted) {
                    return false;
                }
                ArchiveListPage page = fetchPage.apply(nextOptions);
                if (page.cursor() == null) {
                    exhausted = true;
                } else {
                    nextOptions = nextOptions.withCursor(page.cursor());
                }
                buffer.clear();
                for (ArchivedFlowSummary flow : page.flows()) {
                    if (seen.add(versionKey(flow))) {
                        buffer.add(flow);
                    }
                }
                bufferIndex = 0;
            }
            return true;
        }

        @Override
        public ArchivedFlowSummary next() {
            if (!hasNext()) {
                throw new NoSuchElementException("no more archived Flows");
            }
            return buffer.get(bufferIndex++);
        }
    }
}
