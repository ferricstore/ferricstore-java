package com.ferricstore;

/**
 * How long you hold a Flow after a step. Used by {@link FerricStoreClient#step(ClaimedFlow, String,
 * java.util.concurrent.Callable, String)} and {@link FerricStoreClient#advance(ClaimedFlow,
 * String)}.
 *
 * <p>The next step takes long:
 *
 * <pre>{@code
 * DurableStepOptions.builder().leaseMs(600_000).build();
 * }</pre>
 *
 * @param leaseMs how long you hold the Flow from the moment of the step, in milliseconds
 * @param nowMs "now" in milliseconds since 1970, for tests; {@code null} means the clock of this
 *     machine
 */
public record DurableStepOptions(long leaseMs, Long nowMs) {
    private static final long DEFAULT_LEASE_MS = 30_000;

    /**
     * Checks the numbers.
     *
     * @throws IllegalArgumentException if the lease is not positive or the time is negative
     */
    public DurableStepOptions {
        FlowValidation.requirePositive(leaseMs, "leaseMs");
        FlowValidation.requireOptionalNonNegative(nowMs, "nowMs");
    }

    /**
     * A lease of 30 seconds.
     *
     * @return the options
     */
    public static DurableStepOptions defaults() {
        return new DurableStepOptions(DEFAULT_LEASE_MS, null);
    }

    /**
     * Starts the description, with a lease of 30 seconds.
     *
     * <pre>{@code
     * DurableStepOptions.builder().leaseMs(120_000).build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects the settings for {@link DurableStepOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * DurableStepOptions fiveMinutes = DurableStepOptions.builder().leaseMs(300_000).build();
     * }</pre>
     */
    public static final class Builder {
        private long leaseMs = DEFAULT_LEASE_MS;
        private Long nowMs;

        private Builder() {}

        /**
         * How long you hold the Flow. Choose it longer than the next step usually takes.
         *
         * @param value milliseconds; the default is 30,000
         * @return this builder
         */
        public Builder leaseMs(long value) {
            leaseMs = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests.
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
         * @return the options
         * @throws IllegalArgumentException if the lease is not positive or the time is negative
         */
        public DurableStepOptions build() {
            return new DurableStepOptions(leaseMs, nowMs);
        }
    }
}
