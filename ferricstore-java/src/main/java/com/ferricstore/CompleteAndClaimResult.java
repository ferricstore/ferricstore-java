package com.ferricstore;

import java.util.List;

/**
 * What became of both halves of a {@link
 * FerricStoreClient#completeAndClaim(CompleteAndClaimOptions)} call. One can fail while the other
 * works.
 *
 * <p><strong>Look at {@link #claimed()} also when there was an error</strong>: those Flows are
 * yours and wait for you.
 *
 * <pre>{@code
 * ClaimDueOptions next = ClaimDueOptions.builder("send-email", "mailer-1").limit(50).build();
 * CompleteAndClaimResult round =
 *         client.completeAndClaim(CompleteAndClaimOptions.builder(next).build());
 * if (round.hasError()) {
 *     System.err.println("complete: " + round.completeError() + ", claim: " + round.claimError());
 * }
 * round.claimed().forEach(mail -> sendEmail(mail.id()));
 * }</pre>
 *
 * @param completed how many Flows were completed
 * @param claimed the Flows you hold now; empty when nothing was due
 * @param completeError why completing failed; a {@link CompleteItemsException} when only some were
 *     refused; {@code null} when all went well
 * @param claimError why claiming failed; {@code null} when it worked
 */
public record CompleteAndClaimResult(
        int completed,
        List<ClaimedItem> claimed,
        RuntimeException completeError,
        RuntimeException claimError) {
    /** Copies the list, so the result cannot change afterwards. */
    public CompleteAndClaimResult {
        claimed = ImmutableCopies.list(claimed);
    }

    /**
     * Whether one of the halves had a problem.
     *
     * @return {@code true} if {@link #completeError()} or {@link #claimError()} is set
     */
    public boolean hasError() {
        return completeError != null || claimError != null;
    }
}
