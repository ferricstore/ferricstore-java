package com.ferricstore;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * Which work the server sends to you, and how much of it at a time. See {@link
 * FerricStoreClient#openPushSubscription(PushSubscriptionOptions)}.
 *
 * <p>A <em>credit</em> is room for one Flow. The server sends work only while you have credits
 * left, so it cannot flood you.
 *
 * <p>A worker with four threads never holds more than eight jobs:
 *
 * <pre>{@code
 * PushSubscriptionOptions options = PushSubscriptionOptions.builder(
 *                 ClaimDueOptions.builder("resize-photo", "worker-1").leaseMs(60_000).build())
 *         .initialCredits(8)
 *         .maxBatch(4)
 *         .build();
 * }</pre>
 *
 * @param claim the work you want, and how long you hold it
 * @param initialCredits how many Flows the server may send before you grant more
 * @param maxBatch how many Flows come together at most
 * @param onLoginExpiring optional callback invoked when automatic temporary-login self-renewal
 *     begins draining this subscription; {@code null} for none
 * @param workerPool optional worker pool heartbeat configuration ({@code ferricstore2} 0.2.18+);
 *     cannot be combined with explicit {@code claim.preferPartitions()}
 */
public record PushSubscriptionOptions(
        ClaimDueOptions claim,
        int initialCredits,
        int maxBatch,
        Consumer<LoginExpiringEvent> onLoginExpiring,
        WorkerPoolOptions workerPool) {
    static final int MAX_BATCH = 10_000;
    static final int MAX_CREDITS = 100_000;

    /**
     * Checks the numbers and the claim.
     *
     * @throws IllegalArgumentException if a number is out of range, if {@code workerPool} is
     *     combined with explicit {@code preferPartitions}, or if the claim uses a setting that a
     *     subscription does not support: {@code blockMs}, {@code nowMs}, several states, payloads,
     *     named values or an experiment
     */
    public PushSubscriptionOptions {
        Objects.requireNonNull(claim, "claim");
        if (maxBatch < 1 || maxBatch > MAX_BATCH) {
            throw new IllegalArgumentException(
                    "push subscription maxBatch must be between 1 and " + MAX_BATCH);
        }
        if (initialCredits < 0 || initialCredits > MAX_CREDITS) {
            throw new IllegalArgumentException(
                    "push subscription initialCredits must be between 0 and " + MAX_CREDITS);
        }
        if (claim.blockMs() != null) {
            throw new IllegalArgumentException("push subscription claim must leave blockMs unset");
        }
        if (claim.nowMs() != 0
                || !claim.states().isEmpty()
                || Boolean.TRUE.equals(claim.payload())
                || claim.payloadMaxBytes() != null
                || !claim.values().isEmpty()
                || claim.valueMaxBytes() != null
                || claim.forkGroup() != null
                || claim.forkArm() != null) {
            throw new IllegalArgumentException(
                    "push subscription claim cannot use states, nowMs, payload, payloadMaxBytes,"
                            + " values, valueMaxBytes, or fork options");
        }
        if (claim.type() == null || claim.type().isBlank()) {
            throw new IllegalArgumentException("push subscription claim type must not be blank");
        }
        if (claim.worker() == null || claim.worker().isBlank()) {
            throw new IllegalArgumentException("push subscription claim worker must not be blank");
        }
        if (claim.partitionKey() != null && !claim.partitionKeys().isEmpty()) {
            throw new IllegalArgumentException(
                    "partitionKey and partitionKeys are mutually exclusive");
        }
        if (workerPool != null && !claim.preferPartitions().isEmpty()) {
            throw new IllegalArgumentException(
                    "workerPool cannot be combined with explicit preferPartitions");
        }
    }

    /**
     * Creates push subscription options without a login-expiring callback or worker pool.
     *
     * <pre>{@code
     * PushSubscriptionOptions options = new PushSubscriptionOptions(
     *         ClaimDueOptions.builder("resize-photo", "worker-1").build(), 16, 16);
     * }</pre>
     *
     * @param claim the work you want, and how long you hold it
     * @param initialCredits how many Flows the server may send before you grant more
     * @param maxBatch how many Flows come together at most
     */
    public PushSubscriptionOptions(ClaimDueOptions claim, int initialCredits, int maxBatch) {
        this(claim, initialCredits, maxBatch, null, null);
    }

    /**
     * Creates push subscription options without a worker pool.
     *
     * <pre>{@code
     * PushSubscriptionOptions options = new PushSubscriptionOptions(
     *         ClaimDueOptions.builder("resize-photo", "worker-1").build(),
     *         16,
     *         16,
     *         event -> System.out.println("draining: " + event.reason()));
     * }</pre>
     *
     * @param claim the work you want, and how long you hold it
     * @param initialCredits how many Flows the server may send before you grant more
     * @param maxBatch how many Flows come together at most
     * @param onLoginExpiring optional callback invoked on login expiry drain
     */
    public PushSubscriptionOptions(
            ClaimDueOptions claim,
            int initialCredits,
            int maxBatch,
            Consumer<LoginExpiringEvent> onLoginExpiring) {
        this(claim, initialCredits, maxBatch, onLoginExpiring, null);
    }

    /**
     * Starts the description of a subscription.
     *
     * <pre>{@code
     * PushSubscriptionOptions.builder(
     *         ClaimDueOptions.builder("resize-photo", "worker-1").build()).build();
     * }</pre>
     *
     * @param claim the work you want, and how long you hold it
     * @return a new builder with 16 credits and up to 16 Flows in a batch
     */
    public static Builder builder(ClaimDueOptions claim) {
        return new Builder(claim);
    }

    /**
     * Collects the settings for {@link PushSubscriptionOptions}. Every method returns the builder,
     * so calls can be chained.
     *
     * <pre>{@code
     * PushSubscriptionOptions.builder(ClaimDueOptions.builder("resize-photo", "worker-1").build())
     *         .initialCredits(100)
     *         .maxBatch(25)
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final ClaimDueOptions claim;
        private int initialCredits = 16;
        private int maxBatch = 16;
        private Consumer<LoginExpiringEvent> onLoginExpiring;
        private WorkerPoolOptions workerPool;

        private Builder(ClaimDueOptions claim) {
            this.claim = Objects.requireNonNull(claim, "claim");
        }

        /**
         * How many Flows the server may send right away. The default is 16. Grant more with {@link
         * FlowPushSubscription#grantCredits(int)} as you finish.
         *
         * <p>The lease of a Flow starts when it is sent, so do not ask for more than you can finish
         * within it.
         *
         * @param value 0 to 100,000
         * @return this builder
         */
        public Builder initialCredits(int value) {
            this.initialCredits = value;
            return this;
        }

        /**
         * How many Flows come together in one batch at most. The default is 16.
         *
         * @param value 1 to 10,000
         * @return this builder
         */
        public Builder maxBatch(int value) {
            this.maxBatch = value;
            return this;
        }

        /**
         * Registers a callback invoked once when automatic temporary-login self-renewal begins
         * draining this subscription because the login reached its maximum lifetime or was revoked
         * or expired.
         *
         * <pre>{@code
         * PushSubscriptionOptions options = PushSubscriptionOptions.builder(
         *                 ClaimDueOptions.builder("resize-photo", "worker-1").build())
         *         .onLoginExpiring(event -> System.out.println("draining: " + event.reason()))
         *         .build();
         * }</pre>
         *
         * @param value callback to invoke, or {@code null} for none
         * @return this builder
         */
        public Builder onLoginExpiring(Consumer<LoginExpiringEvent> value) {
            this.onLoginExpiring = value;
            return this;
        }

        /**
         * Opts this push subscription into a worker heartbeat pool ({@code ferricstore2} 0.2.18+).
         * When assigned partitions change, the subscription opens a replacement stream with zero
         * initial credits, directs subsequent {@link FlowPushSubscription#grantCredits(int)} calls
         * to the replacement stream, and keeps the previous stream open until its remaining credits
         * are consumed before unsubscribing it so leased Flows are never leaked. Because
         * preferences are advisory, up to that many Flows may still arrive under the previous
         * preference while the previous stream drains.
         *
         * @param value worker pool options, or {@code null} for none
         * @return this builder
         */
        public Builder workerPool(WorkerPoolOptions value) {
            this.workerPool = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link
         *     FerricStoreClient#openPushSubscription(PushSubscriptionOptions)}
         * @throws IllegalArgumentException if a number is out of range, or if the claim uses a
         *     setting that a subscription does not support
         */
        public PushSubscriptionOptions build() {
            return new PushSubscriptionOptions(
                    claim, initialCredits, maxBatch, onLoginExpiring, workerPool);
        }
    }
}
