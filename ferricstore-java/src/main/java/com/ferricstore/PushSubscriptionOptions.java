package com.ferricstore;

import java.util.Objects;

/**
 * Options for opening a credit-based Flow push subscription (ADR-037).
 *
 * <p>The claim describes the jobs the server leases and pushes as credits allow. Batches are sized
 * by {@code maxBatch} ({@code 1..=10_000}) and bounded by granted credits ({@code initialCredits}
 * in {@code 0..=100_000}).
 */
public record PushSubscriptionOptions(ClaimDueOptions claim, int initialCredits, int maxBatch) {
    static final int MAX_BATCH = 10_000;
    static final int MAX_CREDITS = 100_000;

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
    }

    /** Creates a builder with the required claim options. */
    public static Builder builder(ClaimDueOptions claim) {
        return new Builder(claim);
    }

    /** Builder for {@link PushSubscriptionOptions}. */
    public static final class Builder {
        private final ClaimDueOptions claim;
        private int initialCredits = 16;
        private int maxBatch = 16;

        private Builder(ClaimDueOptions claim) {
            this.claim = Objects.requireNonNull(claim, "claim");
        }

        /** Sets the initial credit allowance granted on subscribe ({@code 0..=100_000}). */
        public Builder initialCredits(int value) {
            this.initialCredits = value;
            return this;
        }

        /** Sets the maximum jobs per pushed batch ({@code 1..=10_000}). */
        public Builder maxBatch(int value) {
            this.maxBatch = value;
            return this;
        }

        /** Builds immutable push subscription options. */
        public PushSubscriptionOptions build() {
            return new PushSubscriptionOptions(claim, initialCredits, maxBatch);
        }
    }
}
