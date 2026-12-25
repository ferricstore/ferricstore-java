package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Ends one Flow as failed, because another try would not help. See {@link
 * FerricStoreClient#fail(FailOptions)}.
 *
 * <pre>{@code
 * for (FlowRecord photo : client.claimDue(ClaimDueOptions.builder("resize-photo", "w1").build())) {
 *     client.fail(FailOptions.builder(photo.id(), photo.leaseToken(), photo.fencingToken())
 *             .partitionKey(photo.partitionKey())
 *             .error("the file is not an image")
 *             .build());
 * }
 * }</pre>
 *
 * @param id the Flow
 * @param leaseToken the token of your claim, from {@link ClaimedFlow#leaseToken()}
 * @param fencingToken the number of your claim, from {@link ClaimedFlow#fencingToken()}
 * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
 *     without one
 * @param error what went wrong, encoded by the client's codec; it is kept with the Flow
 * @param payload a new payload; {@code null} keeps the present one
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
public record FailOptions(
        String id,
        String leaseToken,
        long fencingToken,
        String partitionKey,
        Object error,
        Object payload,
        Long ttlMs,
        long nowMs,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        FlowMutationFields mutationFields,
        boolean returnRecord) {
    /** Copies the maps, so a later change to yours has no effect. */
    public FailOptions {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireText(leaseToken, "flow lease token");
        FlowValidation.requireFencingToken(fencingToken);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        mutationFields = mutationFields == null ? FlowMutationFields.empty() : mutationFields;
    }

    /**
     * Starts the description of a failed end.
     *
     * <pre>{@code
     * FailOptions.builder("photo-1", "worker-1:1700000000000:1", 1).error("not an image").build();
     * }</pre>
     *
     * @param id the Flow
     * @param leaseToken the token of your claim, from {@link ClaimedFlow#leaseToken()}
     * @param fencingToken the number of your claim, from {@link ClaimedFlow#fencingToken()}
     * @return a new builder
     */
    public static Builder builder(String id, String leaseToken, long fencingToken) {
        return new Builder(id, leaseToken, fencingToken);
    }

    /**
     * Collects the settings for {@link FailOptions}. Every method returns the builder, so calls can
     * be chained.
     *
     * <p>Keep failed payments for 90 days, so support can look at them:
     *
     * <pre>{@code
     * FailOptions.builder("payment-88", "worker-1:1700000000000:1", 1)
     *         .error(Map.of("reason", "card declined"))
     *         .ttlMs(Duration.ofDays(90).toMillis())
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String id;
        private final String leaseToken;
        private final long fencingToken;
        private String partitionKey;
        private Object error;
        private Object payload;
        private Long ttlMs;
        private long nowMs;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private FlowMutationFields mutationFields = FlowMutationFields.empty();
        private boolean returnRecord;

        private Builder(String id, String leaseToken, long fencingToken) {
            this.id = id;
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
         * What went wrong. It is kept with the Flow for whoever looks into it.
         *
         * @param value any object your codec can encode; {@code null} for none
         * @return this builder
         */
        public Builder error(Object value) {
            this.error = value;
            return this;
        }

        /**
         * Replaces the payload, for example with one that shows how far the work got.
         *
         * @param value any object your codec can encode; {@code null} keeps the present payload
         * @return this builder
         */
        public Builder payload(Object value) {
            this.payload = value;
            return this;
        }

        /**
         * How long the failed Flow can still be read, counted from now.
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
         * @return the options, ready for {@link FerricStoreClient#fail(FailOptions)}
         */
        public FailOptions build() {
            return new FailOptions(
                    id,
                    leaseToken,
                    fencingToken,
                    partitionKey,
                    error,
                    payload,
                    ttlMs,
                    nowMs,
                    values,
                    valueRefs,
                    mutationFields,
                    returnRecord);
        }
    }
}
