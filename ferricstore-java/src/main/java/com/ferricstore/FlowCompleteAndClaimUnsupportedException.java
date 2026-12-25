package com.ferricstore;

/**
 * You asked for one combined "complete and claim" request with {@link
 * CompleteAndClaimOptions.Builder#noFallback(boolean)}, and it cannot be sent that way here.
 *
 * <p>Without {@code noFallback} the SDK completes and claims with two requests instead, which works
 * everywhere.
 *
 * <pre>{@code
 * ClaimDueOptions next = ClaimDueOptions.builder("ship-order", "worker-1").build();
 * try {
 *     client.completeAndClaim(CompleteAndClaimOptions.builder(next).noFallback(true).build());
 * } catch (FlowCompleteAndClaimUnsupportedException older) {
 *     client.completeAndClaim(CompleteAndClaimOptions.builder(next).build());
 * }
 * }</pre>
 */
public final class FlowCompleteAndClaimUnsupportedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this before it sends the request.
     *
     * @param message why the combined request is not possible
     */
    public FlowCompleteAndClaimUnsupportedException(String message) {
        super(message);
    }
}
