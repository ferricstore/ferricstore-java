package com.ferricstore;

import static com.ferricstore.CommandArgs.append;
import static com.ferricstore.CommandArgs.args;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Tries something else on a copy of a Flow, as it was at an earlier moment, without touching the
 * original. Get it with {@link FerricStoreClient#flowForks()}.
 *
 * <p>Use it to compare: the same customer question answered with two prompts, a step that failed
 * run again with the fixed code. Each <em>arm</em> of an experiment is one variant. The copies
 * start at the event you name, and only a worker that asks for the arm gets them, so your ordinary
 * workers never see an experiment.
 *
 * <p>Needs ferricstore2, or FerricStore 0.12.25 or newer.
 *
 * <p>Answer a question three times with a new prompt, from the moment before it was answered:
 *
 * <pre>{@code
 * String event = "1700000000000-3"; // from client.history("question-7", null, 20)
 * client.flowForks().fork("question-7", event, "prompt-test", "friendly",
 *         FlowForks.ForkOptions.builder().count(3).build());
 * ClaimDueOptions copies = ClaimDueOptions.builder("answer-question", "test-worker")
 *         .state(null)
 *         .fork("prompt-test", "friendly")
 *         .limit(3)
 *         .build();
 * for (FlowRecord copy : client.claimDue(copies)) {
 *     System.out.println("answer again: " + copy.payload());
 * }
 * }</pre>
 */
public final class FlowForks {
    private final CommandExecutor executor;

    FlowForks(CommandExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    /**
     * Copies a Flow as it was at an event of its history. The copies are due at once and carry the
     * payload and values the Flow had then.
     *
     * <pre>{@code
     * Map<String, Object> made = client.flowForks().fork(
     *         "question-7", "1700000000000-3", "prompt-test", "formal", null);
     * System.out.println(((List<?>) made.get("ids")).size() + " copy made");
     * }</pre>
     *
     * @param id the Flow to copy
     * @param toEvent the id of the event to start from, out of {@link
     *     FerricStoreClient#history(String, String, int)}
     * @param group the name of the experiment
     * @param arm the name of the variant within the experiment
     * @param options how many copies and what they carry; {@code null} for one copy of a Flow
     *     without a partition
     * @return {@code ids} (the copies), {@code group}, {@code arm}, {@code partition_key} (where
     *     the copies are) and more. Text in the answer is undecoded {@code byte[]}.
     * @throws FlowNotFoundException if there is no such Flow
     * @throws IllegalArgumentException if a name is blank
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
     * Reads how the copies of an experiment do, arm by arm.
     *
     * <pre>{@code
     * Map<?, ?> arms = (Map<?, ?>) client.flowForks().get("prompt-test").get("arms");
     * arms.forEach((arm, result) ->
     *         System.out.println(arm + ": " + ((Map<?, ?>) result).get("counts")));
     * }</pre>
     *
     * @param group the name of the experiment
     * @return {@code arms}: for each arm its {@code type}, its {@code counts} by state, and its
     *     {@code runs}. An experiment nobody has made has no arms. Text in the answer is undecoded
     *     {@code byte[]}.
     */
    public Map<String, Object> get(String group) {
        FlowValidation.requireText(group, "fork group");
        return Resp.map(executor.execute(args(FlowCommand.FORK_GET.wireName(), group)));
    }

    /**
     * Ends all copies of an experiment that are still open. The original Flow is not touched.
     *
     * <pre>{@code
     * Map<String, Object> ended = client.flowForks().cancel("prompt-test", "the friendly one won");
     * System.out.println(((List<?>) ended.get("cancelled")).size() + " copies ended");
     * }</pre>
     *
     * @param group the name of the experiment
     * @param reason why, kept with each copy; {@code null} for none
     * @return {@code cancelled} (ids), {@code already_terminal} (a number) and {@code failed}. Text
     *     in the answer is undecoded {@code byte[]}.
     */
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

    /**
     * How many copies to make, and what they carry.
     *
     * <pre>{@code
     * FlowForks.ForkOptions.builder().count(5).partitionKey("customer-7").build();
     * }</pre>
     *
     * @param count how many copies, 1 to 100; {@code null} means 1
     * @param partitionKey the original's partition; {@code null} for a Flow created without one
     * @param expectedVersion copy only if the original still has this version; {@code null} for any
     * @param runAtMs when the copies are due, in milliseconds since 1970; {@code null} means now
     * @param ttlMs how long to keep the copies, in milliseconds
     * @param attributes facts to add to the copies
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     */
    public record ForkOptions(
            Integer count,
            String partitionKey,
            Long expectedVersion,
            Long runAtMs,
            Long ttlMs,
            Map<String, Object> attributes,
            Long nowMs) {
        /**
         * Checks the numbers and copies the map.
         *
         * @throws IllegalArgumentException if {@code count} is not 1 to 100, or the version is
         *     negative
         */
        public ForkOptions {
            if (count != null && (count < 1 || count > 100)) {
                throw new IllegalArgumentException("count must be between 1 and 100");
            }
            FlowValidation.requireOptionalNonNegative(expectedVersion, "expectedVersion");
            attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
        }

        /**
         * Starts the description of the copies.
         *
         * <pre>{@code
         * FlowForks.ForkOptions.builder().count(10).attribute("prompt", "v2").build();
         * }</pre>
         *
         * @return a new builder for one copy
         */
        public static ForkOptionsBuilder builder() {
            return new ForkOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link ForkOptions}. Every method returns the builder, so calls can
     * be chained.
     *
     * <pre>{@code
     * FlowForks.ForkOptions.builder()
     *         .count(3)
     *         .partitionKey("customer-7")
     *         .attribute("prompt", "friendly")
     *         .build();
     * }</pre>
     */
    public static final class ForkOptionsBuilder {
        private Integer count;
        private String partitionKey;
        private Long expectedVersion;
        private Long runAtMs;
        private Long ttlMs;
        private final Map<String, Object> attributes = new LinkedHashMap<>();
        private Long nowMs;

        private ForkOptionsBuilder() {}

        /**
         * How many copies to make. Models do not answer the same way twice, so several copies tell
         * more than one.
         *
         * @param value 1 to 100; the default is 1
         * @return this builder
         */
        public ForkOptionsBuilder count(int value) {
            this.count = value;
            return this;
        }

        /**
         * The partition the original was created with. With a wrong or missing one it is not found.
         *
         * @param value the partition key; {@code null} for a Flow created without one
         * @return this builder
         */
        public ForkOptionsBuilder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        /**
         * Copies only if the original has not changed since you looked at it.
         *
         * @param value the version you saw, from {@link FlowRecord#version()}
         * @return this builder
         */
        public ForkOptionsBuilder expectedVersion(long value) {
            this.expectedVersion = value;
            return this;
        }

        /**
         * Holds the copies back until a time.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public ForkOptionsBuilder runAtMs(long value) {
            this.runAtMs = value;
            return this;
        }

        /**
         * How long to keep the copies.
         *
         * @param value milliseconds
         * @return this builder
         */
        public ForkOptionsBuilder ttlMs(long value) {
            this.ttlMs = value;
            return this;
        }

        /**
         * Adds a fact to every copy, such as the variant it tries, so you can search by it later.
         *
         * @param name the name
         * @param value a text, a number, or {@code true} or {@code false}
         * @return this builder
         */
        public ForkOptionsBuilder attribute(String name, Object value) {
            this.attributes.put(name, value);
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public ForkOptionsBuilder nowMs(long value) {
            this.nowMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowForks#fork(String, String, String, String,
         *     ForkOptions)}
         * @throws IllegalArgumentException if {@code count} is not 1 to 100, or the version is
         *     negative
         */
        public ForkOptions build() {
            return new ForkOptions(
                    count, partitionKey, expectedVersion, runAtMs, ttlMs, attributes, nowMs);
        }
    }
}
