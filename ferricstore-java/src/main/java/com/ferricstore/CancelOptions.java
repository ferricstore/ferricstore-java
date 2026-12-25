package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Ends one Flow because nobody wants it any more. See {@link
 * FerricStoreClient#cancel(CancelOptions)}.
 *
 * <p>The customer cancels, also when a worker holds the order right now:
 *
 * <pre>{@code
 * FlowRecord order = client.get("order-1001", "customer-7");
 * if (order != null) {
 *     client.cancel(CancelOptions.builder(order.id(), order.fencingToken())
 *             .leaseToken(order.leaseToken())
 *             .partitionKey(order.partitionKey())
 *             .reason("the customer changed their mind")
 *             .build());
 * }
 * }</pre>
 *
 * @param id the Flow
 * @param fencingToken its present fencing token, from {@link FlowRecord#fencingToken()}; 0 for a
 *     Flow that was never claimed
 * @param leaseToken the token of the present claim, when a worker holds the Flow; otherwise {@code
 *     null}
 * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
 *     without one
 * @param reason why, encoded by the client's codec; it is kept as the Flow's error
 * @param ttlMs keep the Flow this long from now, in milliseconds; {@code null} means its retention
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param values named values to store with the Flow in the same step
 * @param valueRefs named values to store by reference in the same step
 * @param mutationFields changes to attributes and named values in the same step; {@code null} for
 *     none
 * @param returnRecord {@code true} to get the {@link FlowRecord} back
 */
public record CancelOptions(
        String id,
        long fencingToken,
        String leaseToken,
        String partitionKey,
        Object reason,
        Long ttlMs,
        long nowMs,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        FlowMutationFields mutationFields,
        boolean returnRecord) {
    /** Copies the maps, so a later change to yours has no effect. */
    public CancelOptions {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireFencingToken(fencingToken);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        mutationFields = mutationFields == null ? FlowMutationFields.empty() : mutationFields;
    }

    /**
     * Starts the description of a cancellation.
     *
     * <pre>{@code
     * CancelOptions.builder("order-1001", 0).partitionKey("customer-7").build();
     * }</pre>
     *
     * @param id the Flow
     * @param fencingToken its present fencing token, from {@link FlowRecord#fencingToken()}; 0 for
     *     a Flow that was never claimed
     * @return a new builder
     */
    public static Builder builder(String id, long fencingToken) {
        return new Builder(id, fencingToken);
    }

    /**
     * Collects the settings for {@link CancelOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * CancelOptions.builder("order-1001", 0)
     *         .partitionKey("customer-7")
     *         .reason("ordered twice")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String id;
        private final long fencingToken;
        private String leaseToken;
        private String partitionKey;
        private Object reason;
        private Long ttlMs;
        private long nowMs;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private FlowMutationFields mutationFields = FlowMutationFields.empty();
        private boolean returnRecord;

        private Builder(String id, long fencingToken) {
            this.id = id;
            this.fencingToken = fencingToken;
        }

        /**
         * Cancels a Flow that a worker holds. The worker notices with its next command, which fails
         * with a {@link StaleLeaseException}.
         *
         * @param value the token of the present claim, from {@link FlowRecord#leaseToken()}; {@code
         *     null} for a Flow that nobody holds
         * @return this builder
         */
        public Builder leaseToken(String value) {
            this.leaseToken = value;
            return this;
        }

        /**
         * The partition the Flow was created with. With a wrong or missing one the Flow is not
         * found.
         *
         * @param value the partition key; {@code null} for a Flow created without one
         * @return this builder
         */
        public Builder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        /**
         * Why the Flow is cancelled. It is kept as the Flow's error.
         *
         * @param value any object your codec can encode; {@code null} for none
         * @return this builder
         */
        public Builder reason(Object value) {
            this.reason = value;
            return this;
        }

        /**
         * How long the cancelled Flow can still be read, counted from now.
         *
         * @param value milliseconds; without it the retention of the Flow counts
         * @return this builder
         */
        public Builder ttlMs(long value) {
            this.ttlMs = value;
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
         * Stores a named value with the Flow in the same step, for later steps to read. When the
         * Flow has another value under this name, the whole command is refused, unless you allow
         * the change with {@link FlowMutationFields.Builder#overrideValue(String)}.
         *
         * @param name up to 256 bytes
         * @param value any object your codec can encode
         * @return this builder
         */
        public Builder value(String name, Object value) {
            values.put(name, value);
            return this;
        }

        /**
         * Gives the Flow a named value that is stored already, in the same step. It must be in the
         * Flow's partition.
         *
         * @param name the name in this Flow
         * @param value the reference
         * @return this builder
         */
        public Builder valueRef(String name, String value) {
            valueRefs.put(name, value);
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
            mutationFields = value;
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
         * @return the options, ready for {@link FerricStoreClient#cancel(CancelOptions)}
         */
        public CancelOptions build() {
            return new CancelOptions(
                    id,
                    fencingToken,
                    leaseToken,
                    partitionKey,
                    reason,
                    ttlMs,
                    nowMs,
                    values,
                    valueRefs,
                    mutationFields,
                    returnRecord);
        }
    }
}
