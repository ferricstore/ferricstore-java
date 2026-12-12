package com.ferricstore;

/**
 * Thrown by {@link FerricStoreClient#completeAndClaim(CompleteAndClaimOptions)} when {@code
 * noFallback} is enabled and the request cannot run as one fused {@code FLOW.COMPLETE_AND_CLAIM}
 * native round trip.
 */
public final class FlowCompleteAndClaimUnsupportedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    public FlowCompleteAndClaimUnsupportedException(String message) {
        super(message);
    }
}
