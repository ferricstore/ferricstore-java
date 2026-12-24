package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Reports a failed try of one Flow that is worth another one. See {@link
 * FerricStoreClient#retry(RetryOptions)}.
 *
 * <pre>{@code
 * for (FlowRecord mail : client.claimDue(ClaimDueOptions.builder("send-email", "mailer-1").build())) {
 *     client.retry(RetryOptions.builder(mail.id(), mail.leaseToken(), mail.fencingToken())
 *             .partitionKey(mail.partitionKey())
 *             .error("the mail server answered 503")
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
 * @param payload a new payload for the next try; {@code null} keeps the present one
 * @param runAtMs try again at this time, in milliseconds since 1970; 0 takes the wait of the policy
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param values must be empty: a retry cannot store named values
 * @param valueRefs must be empty: a retry cannot store named values
 * @param mutationFields changes to attributes in the same step; named values cannot be changed
 * @param returnRecord {@code true} to get the {@link FlowRecord} back
 */
public record RetryOptions(
        String id,
        String leaseToken,
        long fencingToken,
        String partitionKey,
        Object error,
        Object payload,
        long runAtMs,
        long nowMs,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        FlowMutationFields mutationFields,
        boolean returnRecord) {
    /** Copies the maps, so a later change to yours has no effect. */
    public RetryOptions {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireText(leaseToken, "flow lease token");
        FlowValidation.requireFencingToken(fencingToken);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        mutationFields = mutationFields == null ? FlowMutationFields.empty() : mutationFields;
    }

    /**
     * Starts the description of a failed try.
     *
     * <pre>{@code
     * RetryOptions.builder("mail-1", "mailer-1:1700000000000:1", 1).error("503").build();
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
     * Collects the settings for {@link RetryOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <p>The partner says when its limit ends, so wait exactly that long:
     *
     * <pre>{@code
     * long limitEnds = System.currentTimeMillis() + 30_000;
     * RetryOptions.builder("sync-7", "worker-1:1700000000000:1", 1)
     *         .error("rate limited")
     *         .runAtMs(limitEnds)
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
        private long runAtMs;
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
         * What went wrong. It is kept with the Flow, and it is the first thing you look for when
         * the Flow has failed for good.
         *
         * @param value any object your codec can encode; {@code null} for none
         * @return this builder
         */
        public Builder error(Object value) {
            this.error = value;
            return this;
        }

        /**
         * Replaces the payload for the next try, for example to continue behind the part that
         * worked.
         *
         * @param value any object your codec can encode; {@code null} keeps the present payload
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
         * Not supported: {@link FerricStoreClient#retry(RetryOptions)} throws {@link
         * UnsupportedOperationException} when a named value is set. Store it before, with {@link
         * FerricStoreClient#valuePut(Object, String, String, String, Long, Boolean)}.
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
         * Not supported: {@link FerricStoreClient#retry(RetryOptions)} throws {@link
         * UnsupportedOperationException} when a named value is set.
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
         * Changes attributes in the same step. Changes to named values are not possible in a retry.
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
         * It costs a second read. Use it to see whether the tries are used up.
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
         * @return the options, ready for {@link FerricStoreClient#retry(RetryOptions)}
         */
        public RetryOptions build() {
            return new RetryOptions(
                    id,
                    leaseToken,
                    fencingToken,
                    partitionKey,
                    error,
                    payload,
                    runAtMs,
                    nowMs,
                    values,
                    valueRefs,
                    mutationFields,
                    returnRecord);
        }
    }
}
