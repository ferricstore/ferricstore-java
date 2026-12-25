package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Ends many claimed Flows as failed with one request. See {@link
 * FerricStoreClient#failMany(FailManyOptions)}.
 *
 * <pre>{@code
 * List<ClaimedItem> scans = client.claimJobs(
 *         ClaimDueOptions.builder("scan-page", "scanner-1").limit(20).build());
 * client.failMany(FailManyOptions.builder(scans)
 *         .error("the document is encrypted")
 *         .independent(true)
 *         .build());
 * }</pre>
 *
 * @param partitionKey the partition of all Flows; {@code null} takes the partition of each item
 * @param items the claimed Flows
 * @param error what went wrong, the same for all of them
 * @param payload a new payload for all of them; {@code null} keeps the present ones
 * @param ttlMs keep the Flows this long from now, in milliseconds; {@code null} means their
 *     retention
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param independent {@code true} decides each Flow on its own; otherwise one refused Flow refuses
 *     all of its partition
 * @param values named values to store with the Flow in the same step
 * @param valueRefs named values to store by reference in the same step
 * @param mutationFields changes to attributes and named values in the same step; {@code null} for
 *     none
 */
public record FailManyOptions(
        String partitionKey,
        List<ClaimedItem> items,
        Object error,
        Object payload,
        Long ttlMs,
        long nowMs,
        Boolean independent,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        FlowMutationFields mutationFields) {
    /** Copies the list and the maps, so a later change to yours has no effect. */
    public FailManyOptions {
        items = ImmutableCopies.list(items);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        mutationFields = mutationFields == null ? FlowMutationFields.empty() : mutationFields;
    }

    /**
     * Starts the description of a failed end for many Flows.
     *
     * <pre>{@code
     * FailManyOptions.builder(List.of(
     *         new ClaimedItem("scan-1", "scanner-1:1700000000000:1", 1, null))).build();
     * }</pre>
     *
     * @param items the claimed Flows, with their tokens. With an empty list nothing is sent
     * @return a new builder
     */
    public static Builder builder(List<ClaimedItem> items) {
        return new Builder(items);
    }

    /**
     * Collects the settings for {@link FailManyOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * FailManyOptions.builder(List.of(
     *                 new ClaimedItem("scan-1", "scanner-1:1700000000000:1", 1, null)))
     *         .error("the document is encrypted")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final List<ClaimedItem> items;
        private String partitionKey;
        private Object error;
        private Object payload;
        private Long ttlMs;
        private long nowMs;
        private Boolean independent;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private FlowMutationFields mutationFields = FlowMutationFields.empty();

        private Builder(List<ClaimedItem> items) {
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
         * What went wrong, kept with every Flow.
         *
         * @param value any object your codec can encode; {@code null} for none
         * @return this builder
         */
        public Builder error(Object value) {
            this.error = value;
            return this;
        }

        /**
         * Replaces the payload of every Flow.
         *
         * @param value any object your codec can encode; {@code null} keeps the present ones
         * @return this builder
         */
        public Builder payload(Object value) {
            this.payload = value;
            return this;
        }

        /**
         * How long the failed Flows can still be read, counted from now.
         *
         * @param value milliseconds; without it the retention of each Flow counts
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
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#failMany(FailManyOptions)}
         */
        public FailManyOptions build() {
            return new FailManyOptions(
                    partitionKey,
                    items,
                    error,
                    payload,
                    ttlMs,
                    nowMs,
                    independent,
                    Map.copyOf(values),
                    Map.copyOf(valueRefs),
                    mutationFields);
        }
    }
}
