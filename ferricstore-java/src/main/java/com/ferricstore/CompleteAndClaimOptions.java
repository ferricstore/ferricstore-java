package com.ferricstore;

import java.util.Objects;

/**
 * Options for {@link FerricStoreClient#completeAndClaim(CompleteAndClaimOptions)} (ADR-036).
 *
 * <p>When the server advertises {@code flow_complete_and_claim_v1} and both halves fit the compact
 * wire format, completions and the next claim execute in one native round trip. Otherwise the
 * client falls back before sending to {@code FLOW.COMPLETE_MANY} followed by {@code
 * FLOW.CLAIM_DUE}, unless {@code noFallback} is set.
 */
public record CompleteAndClaimOptions(
        CompleteManyOptions complete, ClaimDueOptions claim, boolean noFallback) {
    public CompleteAndClaimOptions {
        Objects.requireNonNull(claim, "claim");
    }

    /** Creates a builder with the required claim options. */
    public static Builder builder(ClaimDueOptions claim) {
        return new Builder(claim);
    }

    /** Builder for {@link CompleteAndClaimOptions}. */
    public static final class Builder {
        private CompleteManyOptions complete;
        private final ClaimDueOptions claim;
        private boolean noFallback;

        private Builder(ClaimDueOptions claim) {
            this.claim = Objects.requireNonNull(claim, "claim");
        }

        /**
         * Sets the completions to apply before claiming. Omit or pass empty items to claim only.
         */
        public Builder complete(CompleteManyOptions value) {
            this.complete = value;
            return this;
        }

        /**
         * When {@code true}, fails locally with {@link FlowCompleteAndClaimUnsupportedException}
         * instead of running two separate requests when fused execution is unavailable.
         */
        public Builder noFallback(boolean value) {
            this.noFallback = value;
            return this;
        }

        /** Builds immutable options. */
        public CompleteAndClaimOptions build() {
            return new CompleteAndClaimOptions(complete, claim, noFallback);
        }
    }
}
