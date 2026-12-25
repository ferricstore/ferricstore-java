package com.ferricstore;

/**
 * A push subscription is not possible here: the client uses HTTP, or the server is too old.
 *
 * <p>Fall back to asking for work with {@link FerricStoreClient#claimJobs(ClaimDueOptions)}, or let
 * a {@link QueueWorker} do it.
 *
 * <pre>{@code
 * try (FlowPushSubscription jobs = client.openPushSubscription(
 *         PushSubscriptionOptions.builder(
 *                 ClaimDueOptions.builder("ship-order", "worker-1").build()).build())) {
 *     jobs.nextBatch(Duration.ofSeconds(1));
 * } catch (FlowPushUnsupportedException noPush) {
 *     client.claimJobs(ClaimDueOptions.builder("ship-order", "worker-1").build());
 * }
 * }</pre>
 */
public final class FlowPushUnsupportedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this when it opens a subscription.
     *
     * @param message why push is not possible
     */
    public FlowPushUnsupportedException(String message) {
        super(message);
    }
}
