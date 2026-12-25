package com.ferricstore;

import static com.ferricstore.CommandArgs.append;
import static com.ferricstore.CommandArgs.appendEncoded;
import static com.ferricstore.CommandArgs.args;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Two special ways to move Flows through their steps. Get it with {@link
 * FerricStoreClient#flowSteps()}.
 *
 * <p>Most programs do not need it: {@link FerricStoreClient#transition(TransitionOptions)} moves a
 * Flow, and a {@link Workflow} runs step after step.
 *
 * <p>Record 2 imports that another system has already done:
 *
 * <pre>{@code
 * client.flowSteps().runMany(FlowSteps.RunManyOptions.builder("import-file", List.of(
 *                 new FlowSteps.RunItem("import-41", "imports"),
 *                 new FlowSteps.RunItem("import-42", "imports")))
 *         .states(List.of("fetched", "stored"))
 *         .worker("importer-1")
 *         .result("ok")
 *         .build());
 * }</pre>
 */
public final class FlowSteps {
    private final CommandExecutor executor;
    private final Codec codec;

    FlowSteps(CommandExecutor executor, Codec codec) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /**
     * Moves a Flow you hold to its next state and keeps it, with new tokens and a new lease. Use it
     * when the same worker does the next step at once.
     *
     * <pre>{@code
     * FlowRecord order = client.startAndClaim(
     *         StartAndClaimOptions.builder("order-1002", "ship-order", "paid", "worker-1").build());
     * FlowRecord next = (FlowRecord) client.flowSteps().continueStep(FlowSteps.ContinueOptions.builder(
     *                 order.id(), order.leaseToken(), order.fencingToken(), "paid", "packed")
     *         .partitionKey(order.partitionKey())
     *         .build());
     * System.out.println("now in " + next.runState());
     * }</pre>
     *
     * @param options the Flow, your tokens and the two states
     * @return the Flow as a {@link FlowRecord} <strong>with new tokens</strong>, or as a {@link
     *     ClaimedItem} when {@link ContinueBuilder#returnJob(boolean)} is set. The old tokens are
     *     worth nothing any more
     * @throws FlowWrongStateException if you claimed the Flow from another state than you say
     * @throws StaleLeaseException if you do not hold the Flow any more
     */
    @Deprecated(since = "0.2.0")
    public Object continueStep(ContinueOptions options) {
        Objects.requireNonNull(options, "options");
        Object effectiveNow = options.nowMs();
        if (effectiveNow == null) {
            effectiveNow = System.currentTimeMillis();
        }
        List<Object> command =
                args(
                        FlowCommand.STEP_CONTINUE.wireName(),
                        options.id(),
                        options.leaseToken(),
                        options.fromState(),
                        options.toState(),
                        "FENCING",
                        options.fencingToken(),
                        "LEASE_MS",
                        options.leaseMs(),
                        "NOW",
                        effectiveNow);
        append(command, "PARTITION", options.partitionKey());
        append(command, "WORKER", options.worker());
        appendEncoded(command, "PAYLOAD", codec, options.payload());
        if (options.returnJob()) {
            command.add("RETURN");
            command.add("JOBS_COMPACT");
        }
        appendEntries(command, "ATTRIBUTE_MERGE", options.attributesMerge());
        appendNames(command, "ATTRIBUTE_DELETE", options.attributesDelete());
        appendEntries(command, "STATE_META", options.stateMeta());
        CommandArgs.appendNamedValues(command, codec, options.values(), options.valueRefs());
        appendNames(command, "DROP_VALUE", options.dropValues());
        appendNames(command, "OVERRIDE_VALUE", options.overrideValues());

        Object response = executor.execute(command);
        if (options.returnJob()) {
            return Resp.claimedItem(response);
        }
        if (response instanceof Map<?, ?> || response instanceof List<?>) {
            return Resp.record(response, codec);
        }
        List<Object> get = args(FlowCommand.GET.wireName(), options.id());
        append(get, "PARTITION", options.partitionKey());
        FlowRecord record = Resp.optionalRecord(executor.execute(get), codec);
        if (record == null) {
            throw new FerricStoreException(
                    "FLOW.STEP_CONTINUE succeeded but record " + options.id() + " was not found");
        }
        return record;
    }

    /**
     * The same as {@link #continueStep(ContinueOptions)} under the server's name for it.
     *
     * <pre>{@code
     * FlowRecord order = client.startAndClaim(
     *         StartAndClaimOptions.builder("order-1003", "ship-order", "paid", "worker-1").build());
     * client.flowSteps().stepContinue(FlowSteps.ContinueOptions.builder(
     *                 order.id(), order.leaseToken(), order.fencingToken(), "paid", "packed")
     *         .partitionKey(order.partitionKey())
     *         .build());
     * }</pre>
     *
     * @param options the Flow, your tokens and the two states
     * @return the Flow with new tokens, as {@link #continueStep(ContinueOptions)} gives it
     */
    @Deprecated(since = "0.2.0")
    public Object stepContinue(ContinueOptions options) {
        return continueStep(options);
    }

    /**
     * Makes many Flows that have already gone through all their steps and are completed, with their
     * history. Use it to record work that was done elsewhere, or to fill a server for a load test.
     *
     * <pre>{@code
     * client.flowSteps().runMany(FlowSteps.RunManyOptions.builder(
     *                 "load-test", List.of(new FlowSteps.RunItem("run-1", "test")))
     *         .steps(3)
     *         .worker("tester")
     *         .build());
     * }</pre>
     *
     * @param options the Flows and their steps
     * @return {@code OK} as {@code byte[]}. When some were refused, a list with one entry for each
     *     Flow: {@code OK}, or {@code error} and the reason, such as "flow already exists"
     */
    public Object runMany(RunManyOptions options) {
        Objects.requireNonNull(options, "options");
        List<Object> command = args(FlowCommand.RUN_STEPS_MANY.wireName(), "TYPE", options.type());
        if (!options.states().isEmpty()) {
            command.add("STATES");
            command.add(options.states());
        } else {
            command.add("STEPS");
            command.add(options.steps());
        }
        command.add("WORKER");
        command.add(options.worker());
        command.add("LEASE_MS");
        command.add(options.leaseMs());
        command.add("NOW");
        Object effectiveNow = options.nowMs();
        command.add(effectiveNow == null ? System.currentTimeMillis() : effectiveNow);
        appendEncoded(command, "PAYLOAD", codec, options.payload());
        appendEncoded(command, "RESULT", codec, options.result());
        append(command, "RETENTION_TTL_MS", options.retentionTtlMs());
        command.add("ITEMS");
        command.add(
                options.items().stream()
                        .map(
                                item -> {
                                    Map<String, Object> value = new LinkedHashMap<>();
                                    value.put("id", item.id());
                                    if (item.partitionKey() != null) {
                                        value.put("partition_key", item.partitionKey());
                                    }
                                    return Map.copyOf(value);
                                })
                        .toList());
        return executor.execute(command);
    }

    private static void appendEntries(List<Object> command, String option, Map<String, ?> values) {
        values.forEach(
                (name, value) -> {
                    command.add(option);
                    command.add(name);
                    command.add(value);
                });
    }

    private static void appendNames(List<Object> command, String option, List<String> names) {
        names.forEach(
                name -> {
                    command.add(option);
                    command.add(name);
                });
    }

    /**
     * One Flow of a {@link FlowSteps#runMany(RunManyOptions)} call.
     *
     * <pre>{@code
     * new FlowSteps.RunItem("import-41", "imports");
     * }</pre>
     *
     * @param id the Flow's name
     * @param partitionKey the partition to put it in; {@code null} lets the server choose
     */
    public record RunItem(String id, String partitionKey) {
        /**
         * Checks the values.
         *
         * @throws IllegalArgumentException if the id or the partition key is blank
         */
        public RunItem {
            FlowValidation.requireText(id, "run_steps_many item id");
            if (partitionKey != null) {
                FlowValidation.requireText(partitionKey, "run_steps_many item partition key");
            }
        }
    }

    /**
     * Which Flow goes on to which state. See {@link FlowSteps#continueStep(ContinueOptions)}.
     *
     * <pre>{@code
     * FlowSteps.ContinueOptions.builder(
     *         "order-1001", "worker-1:1700000000000:1", 1, "paid", "packed").build();
     * }</pre>
     *
     * @param id the Flow
     * @param leaseToken the token of your claim
     * @param fencingToken the number of your claim
     * @param fromState the state you claimed the Flow from
     * @param toState the next state
     * @param leaseMs how long you hold the Flow from now, in milliseconds
     * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
     *     without one
     * @param payload a new payload; {@code null} keeps the present one
     * @param values named values to store with the Flow in the same step
     * @param valueRefs named values to store by reference in the same step
     * @param dropValues named values to remove
     * @param overrideValues named values that may be replaced
     * @param attributesMerge facts to add or change
     * @param attributesDelete facts to remove
     * @param stateMeta facts about the next state
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of this
     *     machine
     * @param worker your name; {@code null} keeps the present one
     * @param returnJob {@code true} for the short answer, a {@link ClaimedItem}
     */
    public record ContinueOptions(
            String id,
            String leaseToken,
            long fencingToken,
            String fromState,
            String toState,
            long leaseMs,
            String partitionKey,
            Object payload,
            Map<String, ?> values,
            Map<String, String> valueRefs,
            List<String> dropValues,
            List<String> overrideValues,
            Map<String, ?> attributesMerge,
            List<String> attributesDelete,
            Map<String, ?> stateMeta,
            Long nowMs,
            String worker,
            boolean returnJob) {
        /**
         * Checks the values and copies the collections.
         *
         * @throws IllegalArgumentException if a text is blank or a number is out of range
         */
        public ContinueOptions {
            FlowValidation.requireText(id, "flow id");
            FlowValidation.requireText(leaseToken, "flow lease token");
            FlowValidation.requireFencingToken(fencingToken);
            FlowValidation.requireText(fromState, "from state");
            FlowValidation.requireText(toState, "to state");
            FlowValidation.requirePositive(leaseMs, "leaseMs");
            FlowValidation.requireOptionalNonNegative(nowMs, "nowMs");
            values = ImmutableCopies.map(values);
            valueRefs = ImmutableCopies.map(valueRefs);
            dropValues = ImmutableCopies.list(dropValues);
            overrideValues = ImmutableCopies.list(overrideValues);
            attributesMerge = ImmutableCopies.map(attributesMerge);
            attributesDelete = ImmutableCopies.list(attributesDelete);
            stateMeta = ImmutableCopies.map(stateMeta);
        }

        /**
         * Starts the description of a step.
         *
         * <pre>{@code
         * FlowSteps.ContinueOptions.builder(
         *                 "order-1001", "worker-1:1700000000000:1", 1, "paid", "packed")
         *         .partitionKey("customer-7")
         *         .leaseMs(60_000)
         *         .build();
         * }</pre>
         *
         * @param id the Flow
         * @param leaseToken the token of your claim
         * @param fencingToken the number of your claim
         * @param fromState the state you claimed the Flow from. Here it is not {@code running},
         *     unlike in {@link TransitionOptions}
         * @param toState the next state
         * @return a new builder with a lease of 30 seconds
         */
        public static ContinueBuilder builder(
                String id, String leaseToken, long fencingToken, String fromState, String toState) {
            return new ContinueBuilder(id, leaseToken, fencingToken, fromState, toState);
        }
    }

    /**
     * Collects the settings for {@link ContinueOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * FlowSteps.ContinueOptions.builder(
     *                 "order-1001", "worker-1:1700000000000:1", 1, "paid", "packed")
     *         .value("box", 12)
     *         .attribute("carrier", "north-post")
     *         .build();
     * }</pre>
     */
    public static final class ContinueBuilder {
        private final String id;
        private final String leaseToken;
        private final long fencingToken;
        private final String fromState;
        private final String toState;
        private long leaseMs = 30_000;
        private String partitionKey;
        private Object payload;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private final List<String> dropValues = new ArrayList<>();
        private final List<String> overrideValues = new ArrayList<>();
        private final Map<String, Object> attributesMerge = new LinkedHashMap<>();
        private final List<String> attributesDelete = new ArrayList<>();
        private final Map<String, Object> stateMeta = new LinkedHashMap<>();
        private Long nowMs;
        private String worker;
        private boolean returnJob;

        private ContinueBuilder(
                String id, String leaseToken, long fencingToken, String fromState, String toState) {
            this.id = id;
            this.leaseToken = leaseToken;
            this.fencingToken = fencingToken;
            this.fromState = fromState;
            this.toState = toState;
        }

        /**
         * How long you hold the Flow for the next step.
         *
         * @param value milliseconds from now; the default is 30,000
         * @return this builder
         */
        public ContinueBuilder leaseMs(long value) {
            leaseMs = value;
            return this;
        }

        /**
         * The partition the Flow was created with. Take it from the claim.
         *
         * @param value the partition key; {@code null} for a Flow created without one
         * @return this builder
         */
        public ContinueBuilder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * Replaces the payload.
         *
         * @param value any object your codec can encode; {@code null} keeps the present payload
         * @return this builder
         */
        public ContinueBuilder payload(Object value) {
            payload = value;
            return this;
        }

        /**
         * Stores a named value with the Flow in the same step.
         *
         * @param name up to 256 bytes
         * @param value any object your codec can encode
         * @return this builder
         */
        public ContinueBuilder value(String name, Object value) {
            values.put(name, value);
            return this;
        }

        /**
         * Gives the Flow a named value that is stored already, in the same partition.
         *
         * @param name the name in this Flow
         * @param value the reference
         * @return this builder
         */
        public ContinueBuilder valueRef(String name, String value) {
            valueRefs.put(name, value);
            return this;
        }

        /**
         * Removes a named value of the Flow.
         *
         * @param name the name
         * @return this builder
         */
        public ContinueBuilder dropValue(String name) {
            dropValues.add(name);
            return this;
        }

        /**
         * Allows a named value that is there already to be replaced.
         *
         * @param name the name
         * @return this builder
         */
        public ContinueBuilder overrideValue(String name) {
            overrideValues.add(name);
            return this;
        }

        /**
         * Adds or changes a fact about the Flow.
         *
         * @param name the name
         * @param value a text, a number, or {@code true} or {@code false}
         * @return this builder
         */
        public ContinueBuilder attribute(String name, Object value) {
            attributesMerge.put(name, value);
            return this;
        }

        /**
         * Removes a fact about the Flow.
         *
         * @param name the name
         * @return this builder
         */
        public ContinueBuilder deleteAttribute(String name) {
            attributesDelete.add(name);
            return this;
        }

        /**
         * Notes a fact about the next state, such as who works on it.
         *
         * @param name the name of the fact
         * @param value a text, a number, or {@code true} or {@code false}
         * @return this builder
         */
        public ContinueBuilder stateMeta(String name, Object value) {
            stateMeta.put(name, value);
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public ContinueBuilder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Changes the name of the worker that holds the Flow.
         *
         * @param value the name
         * @return this builder
         */
        public ContinueBuilder worker(String value) {
            worker = value;
            return this;
        }

        /**
         * Answers with a {@link ClaimedItem}, which saves reading the whole Flow.
         *
         * @param value {@code true} for the short answer; the default is {@code false}
         * @return this builder
         */
        public ContinueBuilder returnJob(boolean value) {
            returnJob = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowSteps#continueStep(ContinueOptions)}
         * @throws IllegalArgumentException if a text is blank or a number is out of range
         */
        public ContinueOptions build() {
            return new ContinueOptions(
                    id,
                    leaseToken,
                    fencingToken,
                    fromState,
                    toState,
                    leaseMs,
                    partitionKey,
                    payload,
                    values,
                    valueRefs,
                    dropValues,
                    overrideValues,
                    attributesMerge,
                    attributesDelete,
                    stateMeta,
                    nowMs,
                    worker,
                    returnJob);
        }
    }

    /**
     * Which Flows to record, and the steps they went through. See {@link
     * FlowSteps#runMany(RunManyOptions)}.
     *
     * <pre>{@code
     * FlowSteps.RunManyOptions.builder("import-file", List.of(new FlowSteps.RunItem("import-41", null)))
     *         .states(List.of("fetched", "stored"))
     *         .worker("importer-1")
     *         .build();
     * }</pre>
     *
     * @param type the kind of work
     * @param items the Flows, at least one
     * @param states the names of the steps, in order; not together with {@code steps}
     * @param steps how many steps, when their names do not matter
     * @param worker the name of the worker that did them
     * @param leaseMs the lease of each step, in milliseconds
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of this
     *     machine
     * @param payload the same payload for every Flow
     * @param result the same result for every Flow
     * @param retentionTtlMs how long to keep the Flows, in milliseconds
     */
    public record RunManyOptions(
            String type,
            List<RunItem> items,
            List<String> states,
            Integer steps,
            String worker,
            long leaseMs,
            Long nowMs,
            Object payload,
            Object result,
            Long retentionTtlMs) {
        /**
         * Checks the values and copies the lists.
         *
         * @throws IllegalArgumentException if there are no items, if not exactly one of {@code
         *     states} and {@code steps} is set, or if another value is blank or out of range
         */
        public RunManyOptions {
            FlowValidation.requireText(type, "flow type");
            items = ImmutableCopies.list(items);
            if (items.isEmpty()) {
                throw new IllegalArgumentException("run_steps_many items must not be empty");
            }
            states = ImmutableCopies.list(states);
            if (states.isEmpty() == (steps == null)) {
                throw new IllegalArgumentException(
                        "run_steps_many requires exactly one of states or steps");
            }
            FlowValidation.requireTextList(states, "run_steps_many states", true);
            if (steps != null) {
                FlowValidation.requirePositive(steps, "run_steps_many steps");
            }
            FlowValidation.requireText(worker, "worker");
            FlowValidation.requirePositive(leaseMs, "leaseMs");
            FlowValidation.requireOptionalNonNegative(nowMs, "nowMs");
            FlowValidation.requireOptionalPositive(retentionTtlMs, "retentionTtlMs");
        }

        /**
         * Starts the description. Then name the steps with {@link RunManyBuilder#states(List)} and
         * the {@link RunManyBuilder#worker(String)}.
         *
         * <pre>{@code
         * FlowSteps.RunManyOptions.builder("load-test", List.of(new FlowSteps.RunItem("run-1", "test")))
         *         .steps(5)
         *         .worker("tester")
         *         .build();
         * }</pre>
         *
         * @param type the kind of work
         * @param items the Flows, at least one
         * @return a new builder
         */
        public static RunManyBuilder builder(String type, List<RunItem> items) {
            return new RunManyBuilder(type, items);
        }
    }

    /**
     * Collects the settings for {@link RunManyOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * FlowSteps.RunManyOptions.builder("import-file", List.of(new FlowSteps.RunItem("import-41", null)))
     *         .states(List.of("fetched", "stored"))
     *         .worker("importer-1")
     *         .retentionTtlMs(86_400_000)
     *         .build();
     * }</pre>
     */
    public static final class RunManyBuilder {
        private final String type;
        private final List<RunItem> items;
        private List<String> states = List.of();
        private Integer steps;
        private String worker;
        private long leaseMs = 30_000;
        private Long nowMs;
        private Object payload;
        private Object result;
        private Long retentionTtlMs;

        private RunManyBuilder(String type, List<RunItem> items) {
            this.type = type;
            this.items = List.copyOf(items);
        }

        /**
         * Names the steps the Flows went through. This replaces {@link #steps(int)}.
         *
         * @param value the states, in order
         * @return this builder
         */
        public RunManyBuilder states(List<String> value) {
            states = List.copyOf(value);
            steps = null;
            return this;
        }

        /**
         * Says only how many steps the Flows went through. This replaces {@link #states(List)}.
         *
         * @param value 1 or more
         * @return this builder
         */
        public RunManyBuilder steps(int value) {
            steps = value;
            states = List.of();
            return this;
        }

        /**
         * Names the worker that did the steps. It is required.
         *
         * @param value the name
         * @return this builder
         */
        public RunManyBuilder worker(String value) {
            worker = value;
            return this;
        }

        /**
         * The lease of each step.
         *
         * @param value milliseconds; the default is 30,000
         * @return this builder
         */
        public RunManyBuilder leaseMs(long value) {
            leaseMs = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public RunManyBuilder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Gives every Flow the same payload.
         *
         * @param value any object your codec can encode
         * @return this builder
         */
        public RunManyBuilder payload(Object value) {
            payload = value;
            return this;
        }

        /**
         * Gives every Flow the same result.
         *
         * @param value any object your codec can encode
         * @return this builder
         */
        public RunManyBuilder result(Object value) {
            result = value;
            return this;
        }

        /**
         * How long to keep the Flows.
         *
         * @param value milliseconds
         * @return this builder
         */
        public RunManyBuilder retentionTtlMs(long value) {
            retentionTtlMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowSteps#runMany(RunManyOptions)}
         * @throws IllegalArgumentException if not exactly one of states and steps is set, the
         *     worker is missing, or another value is out of range
         */
        public RunManyOptions build() {
            return new RunManyOptions(
                    type,
                    items,
                    states,
                    steps,
                    worker,
                    leaseMs,
                    nowMs,
                    payload,
                    result,
                    retentionTtlMs);
        }
    }
}
