package com.ferricstore;

/**
 * What you are about to do outside, written down before you do it. See {@link
 * FerricStoreClient#effectReserve(String, String, String, EffectReserveOptions)}.
 *
 * <pre>{@code
 * EffectReserveOptions charge = EffectReserveOptions.builder("worker-1:1700000000000:1", 1)
 *         .partitionKey("customer-7")
 *         .operationDigest("charge 40.00 EUR to card 7")
 *         .idempotencyKey("order-1001-charge")
 *         .build();
 * }</pre>
 *
 * @param partitionKey the Flow's partition; {@code null} for a Flow created without one
 * @param leaseToken the token of your claim, from {@link ClaimedFlow#leaseToken()}
 * @param fencingToken the number of your claim, from {@link ClaimedFlow#fencingToken()}
 * @param operationDigest what exactly will be done, as a text or its hash
 * @param idempotencyKey the key you give the other system
 * @param governanceScope your own name for the group of effects this belongs to; {@code null} for
 *     none
 * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it was
 *     started with {@code --client-clock true}); {@code null} means the clock of the server
 */
public record EffectReserveOptions(
        String partitionKey,
        String leaseToken,
        long fencingToken,
        String operationDigest,
        String idempotencyKey,
        String governanceScope,
        Long nowMs) {
    /**
     * Checks the values.
     *
     * @throws IllegalArgumentException if the lease token or the digest is blank, or the fencing
     *     token is not positive
     */
    public EffectReserveOptions {
        FlowValidation.requireText(leaseToken, "flow lease token");
        FlowValidation.requireFencingToken(fencingToken);
        FlowValidation.requireText(operationDigest, "effect operation digest");
    }

    /**
     * Starts the description of an effect. Only the worker that holds the Flow may reserve one.
     *
     * <pre>{@code
     * EffectReserveOptions.builder("worker-1:1700000000000:1", 1)
     *         .operationDigest("mail receipt to ada@example.com")
     *         .idempotencyKey("order-1001-receipt")
     *         .build();
     * }</pre>
     *
     * @param leaseToken the token of your claim, from {@link ClaimedFlow#leaseToken()}
     * @param fencingToken the number of your claim, from {@link ClaimedFlow#fencingToken()}
     * @return a new builder
     */
    public static Builder builder(String leaseToken, long fencingToken) {
        return new Builder(leaseToken, fencingToken);
    }

    /**
     * Collects the settings for {@link EffectReserveOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * EffectReserveOptions.builder("worker-1:1700000000000:1", 1)
     *         .partitionKey("customer-7")
     *         .operationDigest("hold room 12 for 2 nights")
     *         .idempotencyKey("trip-4-room")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String leaseToken;
        private final long fencingToken;
        private String partitionKey;
        private String operationDigest;
        private String idempotencyKey;
        private String governanceScope;
        private Long nowMs;

        private Builder(String leaseToken, long fencingToken) {
            this.leaseToken = leaseToken;
            this.fencingToken = fencingToken;
        }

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
         * Says what exactly will be done, so nobody can reserve one thing and do another. The same
         * effect key with another digest is refused.
         *
         * @param value the amount, the address and so on as a text, or the hash of it
         * @return this builder
         */
        public Builder operationDigest(String value) {
            operationDigest = value;
            return this;
        }

        /**
         * The key you also give the other system, which then does the work once even when it is
         * asked twice. The server refuses an effect without it.
         *
         * @param value a text that is the same in every try of this effect
         * @return this builder
         */
        public Builder idempotencyKey(String value) {
            idempotencyKey = value;
            return this;
        }

        /**
         * Puts the effect in a group of your own, for reports.
         *
         * @param value for example {@code payments}
         * @return this builder
         */
        public Builder governanceScope(String value) {
            governanceScope = value;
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
         * @return the options, ready for {@link FerricStoreClient#effectReserve(String, String,
         *     String, EffectReserveOptions)}
         * @throws IllegalArgumentException if the lease token or the digest is blank, or the
         *     fencing token is not positive
         */
        public EffectReserveOptions build() {
            return new EffectReserveOptions(
                    partitionKey,
                    leaseToken,
                    fencingToken,
                    operationDigest,
                    idempotencyKey,
                    governanceScope,
                    nowMs);
        }
    }
}
