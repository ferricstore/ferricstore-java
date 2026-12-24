package com.ferricstore;

/**
 * A step may have been stored, but the answer did not arrive, so the claim you hold may no longer
 * be the valid one.
 *
 * <p>Do not go on with the old claim: a retry, transition or failure sent with it could undo a step
 * that was stored. Leave the Flow alone. When its lease ends, a worker claims it again and
 * continues from what is stored. {@link WorkflowWorker} does this for you.
 *
 * <pre>{@code
 * for (ClaimedItem job : client.claimJobs(ClaimDueOptions.builder("ship-order", "worker-1").build())) {
 *     try {
 *         client.advance(job, "packed");
 *     } catch (DurableMutationOutcomeUnknownException unknown) {
 *         System.err.println(job.id() + " will be claimed again when its lease ends");
 *     }
 * }
 * }</pre>
 */
public final class DurableMutationOutcomeUnknownException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    DurableMutationOutcomeUnknownException(String operation, Throwable cause) {
        super(
                operation
                        + " outcome is unknown; recover or reclaim the workflow instead of reusing"
                        + " the stale claim",
                cause);
    }
}
