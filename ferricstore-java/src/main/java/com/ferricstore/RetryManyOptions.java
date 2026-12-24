package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reports a failed try for many claimed Flows with one request. See {@link
 * FerricStoreClient#retryMany(RetryManyOptions)}.
 *
 * <p>The whole batch failed because the mail server is down:
 *
 * <pre>{@code
 * List<ClaimedItem> mails = client.claimJobs(
 *         ClaimDueOptions.builder("send-email", "mailer-1").limit(100).build());
 * client.retryMany(RetryManyOptions.builder(mails)
 *         .error("the mail server is down")
 *         .independent(true)
 *         .build());
 * }</pre>
 *
 * @param partitionKey the partition of all Flows; {@code null} takes the partition of each item
 * @param items the claimed Flows
 * @param error what went wrong, the same for all of them
 * @param payload a new payload for all of them; {@code null} keeps the present ones
 * @param runAtMs try again at this time, in milliseconds since 1970; 0 takes the wait of the policy
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param independent {@code true} decides each Flow on its own; otherwise one refused Flow refuses
 *     all of its partition
 * @param values must be empty: a retry cannot store named values
 * @param valueRefs must be empty: a retry cannot store named values
 * @param mutationFields changes to attributes in the same step; named values cannot be changed
 */
public record RetryManyOptions(
        String partitionKey,
        List<ClaimedItem> items,
        Object error,
        Object payload,
        long runAtMs,
        long nowMs,
        Boolean independent,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        FlowMutationFields mutationFields) {
    /** Copies the list and the maps, so a later change to yours has no effect. */
    public RetryManyOptions {
        items = ImmutableCopies.list(items);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        mutationFields = mutationFields == null ? FlowMutationFields.empty() : mutationFields;
    }

    /**
     * Starts the description of a failed try for many Flows.
     *
     * <pre>{@code
     * RetryManyOptions.builder(List.of(
     *         new ClaimedItem("mail-1", "mailer-1:1700000000000:1", 1, null))).error("503").build();
     * }</pre>
     *
     * @param items the claimed Flows, with their tokens. With an empty list nothing is sent
     * @return a new builder
     */
    public static Builder builder(List<ClaimedItem> items) {
        return new Builder(items);
    }

    /**
     * Collects the settings for {@link RetryManyOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * RetryManyOptions.builder(List.of(
     *                 new ClaimedItem("mail-1", "mailer-1:1700000000000:1", 1, null)))
     *         .error("the mail server is down")
     *         .runAtMs(System.currentTimeMillis() + 60_000)
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final List<ClaimedItem> items;
        private String partitionKey;
        private Object error;
        private Object payload;
        private long runAtMs;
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
         * Replaces the payload of every Flow for the next try.
         *
         * @param value any object your codec can encode; {@code null} keeps the present ones
         * @return this builder
         */
        public Builder payload(Object value) {
            this.payload = value;
            return this;
        }

        /**
         * When to try again, in place of the wait that the policy of the type gives.
         *
         * @param value milliseconds since 1970; 0 takes the wait of the policy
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
         * Not supported: {@link FerricStoreClient#retryMany(RetryManyOptions)} throws {@link
         * UnsupportedOperationException} when a named value is set.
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
         * Not supported: {@link FerricStoreClient#retryMany(RetryManyOptions)} throws {@link
         * UnsupportedOperationException} when a named value is set.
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
         * Changes attributes of every Flow in the same step. Changes to named values are not
         * possible in a retry.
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
         * @return the options, ready for {@link FerricStoreClient#retryMany(RetryManyOptions)}
         */
        public RetryManyOptions build() {
            return new RetryManyOptions(
                    partitionKey,
                    items,
                    error,
                    payload,
                    runAtMs,
                    nowMs,
                    independent,
                    Map.copyOf(values),
                    Map.copyOf(valueRefs),
                    mutationFields);
        }
    }
}
