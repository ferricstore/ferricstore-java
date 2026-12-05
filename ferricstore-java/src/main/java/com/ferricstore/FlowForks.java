package com.ferricstore;

import static com.ferricstore.CommandArgs.append;
import static com.ferricstore.CommandArgs.args;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Flow forks (FerricStore 0.12.25+): copies of a Flow as it stood at one of its history events, in
 * an isolated lane of a fork group's arm. A fork has the type {@code <type>#fork:<group>:<arm>} and
 * lives in the partition {@code __flow_fork__:<group>}, so live claims of the type never see it;
 * claim an arm with {@link ClaimDueOptions.Builder#fork(String, String)}.
 */
public final class FlowForks {
    private final CommandExecutor executor;

    FlowForks(CommandExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    /**
     * Copies Flow {@code id} as of history event {@code toEvent} into isolated runs of {@code
     * group}'s {@code arm}; the source is not changed. Returns {@code ids}, {@code type} and {@code
     * partition_key}.
     */
    public Map<String, Object> fork(
            String id, String toEvent, String group, String arm, ForkOptions options) {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireText(toEvent, "toEvent");
        FlowValidation.requireText(group, "fork group");
        FlowValidation.requireText(arm, "fork arm");
        ForkOptions effective = options == null ? ForkOptions.builder().build() : options;
        List<Object> command =
                args(
                        FlowCommand.FORK.wireName(),
                        id,
                        "TO_EVENT",
                        toEvent,
                        "GROUP",
                        group,
                        "ARM",
                        arm);
        append(command, "COUNT", effective.count());
        append(command, "PARTITION", effective.partitionKey());
        append(command, "EXPECTED_VERSION", effective.expectedVersion());
        append(command, "RUN_AT", effective.runAtMs());
        append(command, "TTL_MS", effective.ttlMs());
        effective
                .attributes()
                .forEach(
                        (name, value) -> {
                            command.add("ATTRIBUTE");
                            command.add(name);
                            command.add(value);
                        });
        append(command, "NOW", effective.nowMs());
        return Resp.map(executor.execute(command));
    }

    /**
     * A fork group's runs by arm: each arm's {@code type}, {@code counts} by state and {@code
     * runs}.
     */
    public Map<String, Object> get(String group) {
        FlowValidation.requireText(group, "fork group");
        return Resp.map(executor.execute(args(FlowCommand.FORK_GET.wireName(), group)));
    }

    /** Cancels every run of fork group {@code group} that is not terminal. */
    public Map<String, Object> cancel(String group, String reason) {
        FlowValidation.requireText(group, "fork group");
        List<Object> command = args(FlowCommand.FORK_CANCEL.wireName(), group);
        append(command, "REASON", reason);
        return Resp.map(executor.execute(command));
    }

    static void appendForkLane(List<Object> command, ClaimDueOptions options) {
        if ((options.forkGroup() == null) != (options.forkArm() == null)) {
            throw new IllegalArgumentException("forkGroup and forkArm are set together");
        }
        if (options.forkGroup() == null) {
            return;
        }
        if (options.partitionKey() != null || !options.partitionKeys().isEmpty()) {
            throw new IllegalArgumentException(
                    "fork claims take the fork group's partition; drop the partition key");
        }
        append(command, "FORK_GROUP", options.forkGroup());
        append(command, "FORK_ARM", options.forkArm());
    }

    /** Options of {@link #fork}; every field is optional. */
    public record ForkOptions(
            Integer count,
            String partitionKey,
            Long expectedVersion,
            Long runAtMs,
            Long ttlMs,
            Map<String, Object> attributes,
            Long nowMs) {
        public ForkOptions {
            if (count != null && (count < 1 || count > 100)) {
                throw new IllegalArgumentException("count must be between 1 and 100");
            }
            FlowValidation.requireOptionalNonNegative(expectedVersion, "expectedVersion");
            attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
        }

        public static ForkOptionsBuilder builder() {
            return new ForkOptionsBuilder();
        }
    }

    public static final class ForkOptionsBuilder {
        private Integer count;
        private String partitionKey;
        private Long expectedVersion;
        private Long runAtMs;
        private Long ttlMs;
        private final Map<String, Object> attributes = new LinkedHashMap<>();
        private Long nowMs;

        private ForkOptionsBuilder() {}

        public ForkOptionsBuilder count(int value) {
            this.count = value;
            return this;
        }

        public ForkOptionsBuilder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        public ForkOptionsBuilder expectedVersion(long value) {
            this.expectedVersion = value;
            return this;
        }

        public ForkOptionsBuilder runAtMs(long value) {
            this.runAtMs = value;
            return this;
        }

        public ForkOptionsBuilder ttlMs(long value) {
            this.ttlMs = value;
            return this;
        }

        public ForkOptionsBuilder attribute(String name, Object value) {
            this.attributes.put(name, value);
            return this;
        }

        public ForkOptionsBuilder nowMs(long value) {
            this.nowMs = value;
            return this;
        }

        public ForkOptions build() {
            return new ForkOptions(
                    count, partitionKey, expectedVersion, runAtMs, ttlMs, attributes, nowMs);
        }
    }
}
