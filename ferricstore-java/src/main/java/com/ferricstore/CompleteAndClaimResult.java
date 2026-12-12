package com.ferricstore;

import java.util.List;

/**
 * Outcome of {@link FerricStoreClient#completeAndClaim(CompleteAndClaimOptions)}.
 *
 * <p>Each side reports independently: even when {@link #completeError()} is non-null, {@link
 * #claimed()} may still contain newly leased jobs that belong to the caller.
 */
public record CompleteAndClaimResult(
        int completed,
        List<ClaimedItem> claimed,
        RuntimeException completeError,
        RuntimeException claimError) {
    public CompleteAndClaimResult {
        claimed = ImmutableCopies.list(claimed);
    }

    /** Returns {@code true} when either the complete or claim half failed. */
    public boolean hasError() {
        return completeError != null || claimError != null;
    }
}
