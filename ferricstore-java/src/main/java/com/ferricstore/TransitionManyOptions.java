package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Moves many Flows from one state to another with one request. See {@link
 * FerricStoreClient#transitionMany(TransitionManyOptions)}.
 *
 * <p>A price check is done for the whole batch:
 *
 * <pre>{@code
 * ClaimDueOptions batch = ClaimDueOptions.builder("reprice", "worker-1").limit(100).build();
 * List<FencedItem> checked = client.claimJobs(batch).stream()
 *         .map(job -> new FencedItem(
 *                 job.id(), job.fencingToken(), job.leaseToken(), job.partitionKey()))
 *         .toList();
 * client.transitionMany(
 *         TransitionManyOptions.builder("running", "checked", checked).independent(true).build());
 * }</pre>
 *
 * @param partitionKey the partition of all Flows; {@code null} takes the partition of each item
 * @param fromState the state they must be in now; {@code running} for claimed Flows
 * @param toState the next state
 * @param items the Flows with their tokens
 * @param payload a new payload for all of them; {@code null} keeps the present ones
 * @param runAtMs not to be claimed in the new state before this time; 0 means now
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param priority a new priority; {@code null} keeps the present one
 * @param independent {@code true} decides each Flow on its own; otherwise one refused Flow refuses
 *     all of its partition
 * @param values named values to store with the Flow in the same step
 * @param valueRefs named values to store by reference in the same step
 * @param mutationFields changes to attributes and named values in the same step; {@code null} for
 *     none
 * @param returnOkOnSuccess {@code true} for a plain {@code OK} when all of them were moved
 */
public record TransitionManyOptions(
        String partitionKey,
        String fromState,
        String toState,
        List<FencedItem> items,
        Object payload,
        long runAtMs,
        long nowMs,
        Long priority,
        Boolean independent,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        FlowMutationFields mutationFields,
        boolean returnOkOnSuccess) {
    /** Copies the list and the maps, so a later change to yours has no effect. */
    public TransitionManyOptions {
        items = ImmutableCopies.list(items);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        mutationFields = mutationFields == null ? FlowMutationFields.empty() : mutationFields;
    }

    /**
     * Makes the options without {@code returnOkOnSuccess}. The {@link #builder(String, String,
     * List)} is easier to read.
     *
     * <pre>{@code
     * new TransitionManyOptions(null, "paid", "packed",
     *         List.of(new FencedItem("order-1001", 0, "customer-7")),
     *         null, 0, 0, null, true, Map.of(), Map.of(), null);
     * }</pre>
     *
     * @param partitionKey the partition of all Flows; {@code null} takes the partition of each item
     * @param fromState the state they must be in now
     * @param toState the next state
     * @param items the Flows with their tokens
     * @param payload a new payload for all of them
     * @param runAtMs not to be claimed in the new state before this time; 0 means now
     * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for
     *     tests, and ferricstore2 ignores it unless it was started with {@code --client-clock
     *     true}. 0 means the clock
     * @param priority a new priority
     * @param independent {@code true} decides each Flow on its own; otherwise one refused Flow
     *     refuses all of its partition
     * @param values named values to store with the Flow in the same step
     * @param valueRefs named values to store by reference in the same step
     * @param mutationFields changes to attributes and named values in the same step; {@code null}
     *     for none
     */
    public TransitionManyOptions(
            String partitionKey,
            String fromState,
            String toState,
            List<FencedItem> items,
            Object payload,
            long runAtMs,
            long nowMs,
            Long priority,
            Boolean independent,
            Map<String, ?> values,
            Map<String, String> valueRefs,
            FlowMutationFields mutationFields) {
        this(
                partitionKey,
                fromState,
                toState,
                items,
                payload,
                runAtMs,
                nowMs,
                priority,
                independent,
                values,
                valueRefs,
                mutationFields,
                false);
    }

    /**
     * Starts the description of a move of many Flows.
     *
     * <p>Release a batch of orders that waited for the end of the holidays:
     *
     * <pre>{@code
     * TransitionManyOptions.builder("on-hold", "paid",
     *         List.of(new FencedItem("order-1001", 0, "customer-7"))).build();
     * }</pre>
     *
     * @param fromState the state they must be in now; {@code running} for claimed Flows
     * @param toState the next state
     * @param items the Flows with their tokens. With an empty list nothing is sent
     * @return a new builder
     */
    public static Builder builder(String fromState, String toState, List<FencedItem> items) {
        return new Builder(fromState, toState, items);
    }

    /**
     * Collects the settings for {@link TransitionManyOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * TransitionManyOptions.builder("on-hold", "paid",
     *                 List.of(new FencedItem("order-1001", 0, "customer-7")))
     *         .independent(true)
     *         .priority(1)
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String fromState;
        private final String toState;
        private final List<FencedItem> items;
        private String partitionKey;
        private Object payload;
        private long runAtMs;
        private long nowMs;
        private Long priority;
        private Boolean independent;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private FlowMutationFields mutationFields = FlowMutationFields.empty();
        private boolean returnOkOnSuccess;

        private Builder(String fromState, String toState, List<FencedItem> items) {
            this.fromState = fromState;
            this.toState = toState;
            this.items = List.copyOf(items);
        }

        /**
         * The partition all these Flows are in. Leave it out when they are in different ones: each
         * item then brings its own.
         *
         * @param value the partition key; {@code null} takes the partition of each item
         * @return this builder
         */
        public Builder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        /**
         * Gives all Flows the same new payload. Without this each keeps its own.
         *
         * @param value any object your codec can encode
         * @return this builder
         */
        public Builder payload(Object value) {
            this.payload = value;
            return this;
        }

        /**
         * Holds the Flows back in their new state until a time.
         *
         * @param value milliseconds since 1970; 0 means now
         * @return this builder
         */
        public Builder runAtMs(long value) {
            this.runAtMs = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970; 0 means the clock of this machine
         * @return this builder
         */
        public Builder nowMs(long value) {
            this.nowMs = value;
            return this;
        }

        /**
         * Gives all Flows a new priority for the next step.
         *
         * @param value 0, 1 or 2; without this each keeps its own
         * @return this builder
         */
        public Builder priority(long value) {
            this.priority = value;
            return this;
        }

        /**
         * Decides each Flow on its own, so one lost claim does not hold up the others. The call
         * then returns a list with one answer for each.
         *
         * @param value {@code true} to decide one by one; the default is {@code false}
         * @return this builder
         */
        public Builder independent(boolean value) {
            this.independent = value;
            return this;
        }

        /**
         * Stores the same named value with every Flow in the same step.
         *
         * @param name up to 256 bytes
         * @param value any object your codec can encode
         * @return this builder
         */
        public Builder value(String name, Object value) {
            this.values.put(name, value);
            return this;
        }

        /**
         * Gives every Flow a named value that is stored already, in the same step. It must be in
         * the partition of the Flows.
         *
         * @param name the name in each Flow
         * @param ref the reference
         * @return this builder
         */
        public Builder valueRef(String name, String ref) {
            this.valueRefs.put(name, ref);
            return this;
        }

        /**
         * Changes attributes and named values of every Flow in the same step.
         *
         * @param value the changes
         * @return this builder
         */
        public Builder mutationFields(FlowMutationFields value) {
            mutationFields = value;
            return this;
        }

        /**
         * Answers with a plain {@code OK} when every Flow was moved, which saves bytes with large
         * batches.
         *
         * @param value {@code true} for the short answer; the default is {@code false}
         * @return this builder
         */
        public Builder returnOkOnSuccess(boolean value) {
            returnOkOnSuccess = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link
         *     FerricStoreClient#transitionMany(TransitionManyOptions)}
         */
        public TransitionManyOptions build() {
            return new TransitionManyOptions(
                    partitionKey,
                    fromState,
                    toState,
                    items,
                    payload,
                    runAtMs,
                    nowMs,
                    priority,
                    independent,
                    Map.copyOf(values),
                    Map.copyOf(valueRefs),
                    mutationFields,
                    returnOkOnSuccess);
        }
    }
}
