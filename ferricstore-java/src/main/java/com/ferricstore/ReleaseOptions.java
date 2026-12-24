package com.ferricstore;

/**
 * Hands one claimed Flow back without counting a failed try. See {@link
 * FerricStoreClient#release(ReleaseOptions)}.
 *
 * <p>The account this worker uses is at its limit, so let another worker do it:
 *
 * <pre>{@code
 * for (FlowRecord job : client.claimDue(ClaimDueOptions.builder("sync-contacts", "w1").build())) {
 *     client.release(ReleaseOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
 *             .partitionKey(job.partitionKey())
 *             .reason("rate limited")
 *             .build());
 * }
 * }</pre>
 *
 * @param id the Flow
 * @param leaseToken the token of your claim, from {@link ClaimedFlow#leaseToken()}
 * @param fencingToken the number of your claim, from {@link ClaimedFlow#fencingToken()}
 * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
 *     without one
 * @param runAtMs not to be claimed before this time, in milliseconds since 1970; 0 means now
 * @param reason why, 1 to 64 bytes, kept in the history; {@code null} for none
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 */
public record ReleaseOptions(
        String id,
        String leaseToken,
        long fencingToken,
        String partitionKey,
        long runAtMs,
        String reason,
        long nowMs) {
    /**
     * Checks the values.
     *
     * @throws IllegalArgumentException if the id or lease token is blank, a number is negative, or
     *     the reason is not 1 to 64 bytes long
     */
    public ReleaseOptions {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireText(leaseToken, "flow lease token");
        FlowValidation.requireFencingToken(fencingToken);
        FlowValidation.requireNonNegative(runAtMs, "runAtMs");
        FlowValidation.requireNonNegative(nowMs, "nowMs");
        FlowReleases.requireReason(reason);
    }

    /**
     * Starts the description of a hand-back.
     *
     * <pre>{@code
     * ReleaseOptions.builder("sync-7", "worker-1:1700000000000:1", 1).reason("drain").build();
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
     * Collects the settings for {@link ReleaseOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * ReleaseOptions.builder("sync-7", "worker-1:1700000000000:1", 1)
     *         .reason("rate limited")
     *         .runAtMs(System.currentTimeMillis() + 30_000)
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String id;
        private final String leaseToken;
        private final long fencingToken;
        private String partitionKey;
        private long runAtMs;
        private String reason;
        private long nowMs;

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
            partitionKey = value;
            return this;
        }

        /**
         * Holds the Flow back until a time, for example until a rate limit ends.
         *
         * @param value milliseconds since 1970; 0 means that it can be claimed at once
         * @return this builder
         */
        public Builder runAtMs(long value) {
            runAtMs = value;
            return this;
        }

        /**
         * Why the Flow is handed back. It shows in the history.
         *
         * @param value 1 to 64 bytes
         * @return this builder
         */
        public Builder reason(String value) {
            reason = value;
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
            nowMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#release(ReleaseOptions)}
         * @throws IllegalArgumentException if the id or lease token is blank, a number is negative,
         *     or the reason is not 1 to 64 bytes long
         */
        public ReleaseOptions build() {
            return new ReleaseOptions(
                    id, leaseToken, fencingToken, partitionKey, runAtMs, reason, nowMs);
        }
    }
}
