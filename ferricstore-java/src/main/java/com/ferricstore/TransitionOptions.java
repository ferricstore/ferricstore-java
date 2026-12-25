package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Moves one Flow to its next state, where any worker can claim it. See {@link
 * FerricStoreClient#transition(TransitionOptions)}.
 *
 * <p>The order is packed; whoever ships takes it from here:
 *
 * <pre>{@code
 * ClaimDueOptions paid = ClaimDueOptions.builder("ship-order", "packer-1").state("paid").build();
 * for (FlowRecord order : client.claimDue(paid)) {
 *     client.transition(TransitionOptions.builder(
 *                     order.id(), "running", "packed", order.leaseToken(), order.fencingToken())
 *             .partitionKey(order.partitionKey())
 *             .payload(Map.of("box", 12))
 *             .build());
 * }
 * }</pre>
 *
 * @param id the Flow
 * @param fromState the state it must be in now; {@code running} for a Flow you have claimed
 * @param toState the next state
 * @param leaseToken the token of your claim, from {@link ClaimedFlow#leaseToken()}
 * @param fencingToken the number of your claim, from {@link ClaimedFlow#fencingToken()}
 * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
 *     without one
 * @param payload a new payload for the next step; {@code null} keeps the present one
 * @param runAtMs not to be claimed in the new state before this time, in milliseconds since 1970; 0
 *     means now
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param priority a new priority; {@code null} keeps the present one
 * @param values named values to store with the Flow in the same step
 * @param valueRefs named values to store by reference in the same step
 * @param mutationFields changes to attributes and named values in the same step; {@code null} for
 *     none
 * @param returnRecord {@code true} to get the {@link FlowRecord} back
 */
public record TransitionOptions(
        String id,
        String fromState,
        String toState,
        String leaseToken,
        long fencingToken,
        String partitionKey,
        Object payload,
        long runAtMs,
        long nowMs,
        Long priority,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        FlowMutationFields mutationFields,
        boolean returnRecord) {
    /** Copies the maps, so a later change to yours has no effect. */
    public TransitionOptions {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireText(fromState, "flow from state");
        FlowValidation.requireText(toState, "flow to state");
        FlowValidation.requireText(leaseToken, "flow lease token");
        FlowValidation.requireFencingToken(fencingToken);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        mutationFields = mutationFields == null ? FlowMutationFields.empty() : mutationFields;
    }

    /**
     * Starts the description of a move.
     *
     * <pre>{@code
     * TransitionOptions.builder("order-1001", "running", "packed", "worker-1:1700000000000:1", 1)
     *         .build();
     * }</pre>
     *
     * @param id the Flow
     * @param fromState the state it must be in now. <strong>For a Flow you have claimed this is
     *     {@code running}</strong>, not the state you claimed it from
     * @param toState the next state; not {@code running}, and not an end such as {@code completed}
     * @param leaseToken the token of your claim, from {@link ClaimedFlow#leaseToken()}
     * @param fencingToken the number of your claim, from {@link ClaimedFlow#fencingToken()}
     * @return a new builder
     */
    public static Builder builder(
            String id, String fromState, String toState, String leaseToken, long fencingToken) {
        return new Builder(id, fromState, toState, leaseToken, fencingToken);
    }

    /**
     * Collects the settings for {@link TransitionOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <p>Ask the customer again in a day:
     *
     * <pre>{@code
     * TransitionOptions.builder("order-1001", "running", "remind", "worker-1:1700000000000:1", 1)
     *         .runAtMs(System.currentTimeMillis() + Duration.ofDays(1).toMillis())
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String id;
        private final String fromState;
        private final String toState;
        private final String leaseToken;
        private final long fencingToken;
        private String partitionKey;
        private Object payload;
        private long runAtMs;
        private long nowMs;
        private Long priority;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private FlowMutationFields mutationFields = FlowMutationFields.empty();
        private boolean returnRecord;

        private Builder(
                String id, String fromState, String toState, String leaseToken, long fencingToken) {
            this.id = id;
            this.fromState = fromState;
            this.toState = toState;
            this.leaseToken = leaseToken;
            this.fencingToken = fencingToken;
        }

        /**
         * The partition the Flow was created with. Take it from the claim: with a wrong or missing
         * one the Flow is not found.
         *
         * @param value the partition key; {@code null} for a Flow created without one
         * @return this builder
         */
        public Builder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        /**
         * Replaces the payload, so the next step gets what it needs. Without this the payload stays
         * as it is.
         *
         * @param value any object your codec can encode; {@code null} keeps the present payload
         * @return this builder
         */
        public Builder payload(Object value) {
            this.payload = value;
            return this;
        }

        /**
         * Holds the Flow back in its new state until a time.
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
         * Gives the Flow a new priority for the next step.
         *
         * @param value 0, 1 or 2; without this it keeps its priority
         * @return this builder
         */
        public Builder priority(long value) {
            this.priority = value;
            return this;
        }

        /**
         * Stores a named value with the Flow in the same step, for later steps to read. When the
         * Flow has another value under this name, the whole command is refused, unless you allow
         * the change with {@link FlowMutationFields.Builder#overrideValue(String)}.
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
         * Gives the Flow a named value that is stored already, in the same step. It must be in the
         * Flow's partition.
         *
         * @param name the name in this Flow
         * @param ref the reference
         * @return this builder
         */
        public Builder valueRef(String name, String ref) {
            this.valueRefs.put(name, ref);
            return this;
        }

        /**
         * Changes attributes and named values in the same step, so either all of it happens or
         * nothing.
         *
         * @param value the changes
         * @return this builder
         */
        public Builder mutationFields(FlowMutationFields value) {
            this.mutationFields = value;
            return this;
        }

        /**
         * Makes the call return the {@link FlowRecord} as it is afterwards, instead of {@code OK}.
         * It costs a second read.
         *
         * @param value {@code true} for the record; the default is {@code false}
         * @return this builder
         */
        public Builder returnRecord(boolean value) {
            this.returnRecord = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#transition(TransitionOptions)}
         */
        public TransitionOptions build() {
            return new TransitionOptions(
                    id,
                    fromState,
                    toState,
                    leaseToken,
                    fencingToken,
                    partitionKey,
                    payload,
                    runAtMs,
                    nowMs,
                    priority,
                    Map.copyOf(values),
                    Map.copyOf(valueRefs),
                    mutationFields,
                    returnRecord);
        }
    }
}
