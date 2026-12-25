package com.ferricstore;

import java.util.Objects;

/**
 * Reports finished Flows and asks for the next ones in one request. See {@link
 * FerricStoreClient#completeAndClaim(CompleteAndClaimOptions)}.
 *
 * <p>A loop that needs one request for each round instead of two:
 *
 * <pre>{@code
 * ClaimDueOptions next = ClaimDueOptions.builder("send-email", "mailer-1").limit(50).build();
 * List<ClaimedItem> mails = client.claimJobs(next);
 * while (!mails.isEmpty()) {
 *     mails.forEach(mail -> sendEmail(mail.id()));
 *     mails = client.completeAndClaim(CompleteAndClaimOptions.builder(next)
 *                     .complete(CompleteManyOptions.builder(mails).independent(true).build())
 *                     .build())
 *             .claimed();
 * }
 * }</pre>
 *
 * @param complete the finished Flows; {@code null} for none
 * @param claim which work to take next
 * @param noFallback {@code true} to fail rather than send two requests
 */
public record CompleteAndClaimOptions(
        CompleteManyOptions complete, ClaimDueOptions claim, boolean noFallback) {
    /** Checks that the claim is there. */
    public CompleteAndClaimOptions {
        Objects.requireNonNull(claim, "claim");
    }

    /**
     * Starts the description of a round.
     *
     * <pre>{@code
     * CompleteAndClaimOptions.builder(
     *         ClaimDueOptions.builder("send-email", "mailer-1").limit(50).build()).build();
     * }</pre>
     *
     * @param claim which work to take next; it is claimed in the short form, without payloads
     * @return a new builder
     */
    public static Builder builder(ClaimDueOptions claim) {
        return new Builder(claim);
    }

    /**
     * Collects the settings for {@link CompleteAndClaimOptions}. Every method returns the builder,
     * so calls can be chained.
     *
     * <pre>{@code
     * CompleteAndClaimOptions.builder(ClaimDueOptions.builder("send-email", "mailer-1").build())
     *         .complete(CompleteManyOptions.builder(List.of(
     *                 new ClaimedItem("mail-1", "mailer-1:1700000000000:1", 1, null))).build())
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private CompleteManyOptions complete;
        private final ClaimDueOptions claim;
        private boolean noFallback;

        private Builder(ClaimDueOptions claim) {
            this.claim = Objects.requireNonNull(claim, "claim");
        }

        /**
         * The finished Flows to report before the claim.
         *
         * @param value the Flows with their result; without this, or with an empty list, the call
         *     only claims
         * @return this builder
         */
        public Builder complete(CompleteManyOptions value) {
            this.complete = value;
            return this;
        }

        /**
         * Fails instead of sending two requests when the connection or the options do not allow one
         * combined request. Useful when you measure, or when you want to notice that a server is
         * too old.
         *
         * @param value {@code true} to get a {@link FlowCompleteAndClaimUnsupportedException}; the
         *     default {@code false} sends two requests
         * @return this builder
         */
        public Builder noFallback(boolean value) {
            this.noFallback = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link
         *     FerricStoreClient#completeAndClaim(CompleteAndClaimOptions)}
         */
        public CompleteAndClaimOptions build() {
            return new CompleteAndClaimOptions(complete, claim, noFallback);
        }
    }
}
