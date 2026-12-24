package com.ferricstore;

/**
 * How a reserved effect turned out. Used by {@link FerricStoreClient#effectConfirm(String, String,
 * EffectStatusOptions)} and its siblings.
 *
 * <pre>{@code
 * EffectStatusOptions paid = EffectStatusOptions.builder()
 *         .partitionKey("customer-7")
 *         .lease("worker-1:1700000000000:1", 1)
 *         .externalId("ch_9")
 *         .latencyMs(230)
 *         .build();
 * }</pre>
 *
 * @param partitionKey the Flow's partition; {@code null} for a Flow created without one
 * @param leaseToken the token of your claim, from {@link ClaimedFlow#leaseToken()}
 * @param fencingToken the number of your claim, from {@link ClaimedFlow#fencingToken()}
 * @param externalId what the other system calls it, such as the number of the charge
 * @param error for a failed effect: what went wrong
 * @param reason for an effect that was undone: why
 * @param latencyMs how long the other system took, in milliseconds
 * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it was
 *     started with {@code --client-clock true}); {@code null} means the clock of the server
 */
public record EffectStatusOptions(
        String partitionKey,
        String leaseToken,
        Long fencingToken,
        String externalId,
        String error,
        String reason,
        Long latencyMs,
        Long nowMs) {
    /**
     * Checks the values.
     *
     * @throws IllegalArgumentException if the lease token is blank or the fencing token is not
     *     positive
     */
    public EffectStatusOptions {
        if (fencingToken != null) {
            FlowValidation.requireFencingToken(fencingToken);
        }
        if (leaseToken != null) {
            FlowValidation.requireText(leaseToken, "flow lease token");
        }
    }

    /**
     * Starts the description of an outcome.
     *
     * <pre>{@code
     * EffectStatusOptions.builder()
     *         .lease("worker-1:1700000000000:1", 1)
     *         .error("the card was declined")
     *         .build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects the settings for {@link EffectStatusOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * EffectStatusOptions.builder()
     *         .lease("worker-1:1700000000000:1", 1)
     *         .reason("the customer cancelled the room")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private String partitionKey;
        private String leaseToken;
        private Long fencingToken;
        private String externalId;
        private String error;
        private String reason;
        private Long latencyMs;
        private Long nowMs;

        /** Starts with nothing set; {@link EffectStatusOptions#builder()} does the same. */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Builder() {}

        /**
         * The partition the Flow was created with. Take it from the claim.
         *
         * @param value the partition key; {@code null} for a Flow created without one
         * @return this builder
         */
        public Builder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * Proves that you hold the Flow. The server refuses an outcome without it.
         *
         * @param token the token of your claim, from {@link ClaimedFlow#leaseToken()}
         * @param fencing the number of your claim, from {@link ClaimedFlow#fencingToken()}
         * @return this builder
         */
        public Builder lease(String token, long fencing) {
            leaseToken = token;
            fencingToken = fencing;
            return this;
        }

        /**
         * Notes what the other system calls it, so you can find it there later.
         *
         * @param value for example the number of the charge
         * @return this builder
         */
        public Builder externalId(String value) {
            externalId = value;
            return this;
        }

        /**
         * Says why the effect did not happen; for {@link FerricStoreClient#effectFail(String,
         * String, EffectStatusOptions)}.
         *
         * @param value what went wrong
         * @return this builder
         */
        public Builder error(String value) {
            error = value;
            return this;
        }

        /**
         * Says why the effect was undone; for {@link FerricStoreClient#effectCompensate(String,
         * String, EffectStatusOptions)}.
         *
         * @param value the reason
         * @return this builder
         */
        public Builder reason(String value) {
            reason = value;
            return this;
        }

        /**
         * Notes how long the other system took.
         *
         * @param value milliseconds
         * @return this builder
         */
        public Builder latencyMs(long value) {
            latencyMs = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public Builder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for confirming, failing or compensating an effect
         * @throws IllegalArgumentException if the lease token is blank or the fencing token is not
         *     positive
         */
        public EffectStatusOptions build() {
            return new EffectStatusOptions(
                    partitionKey,
                    leaseToken,
                    fencingToken,
                    externalId,
                    error,
                    reason,
                    latencyMs,
                    nowMs);
        }
    }
}
