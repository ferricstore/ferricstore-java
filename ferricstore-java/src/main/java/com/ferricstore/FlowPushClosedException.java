package com.ferricstore;

/**
 * The push subscription is closed and everything it received has been handed out. This is how a
 * loop over {@link FlowPushSubscription#nextBatch()} ends.
 *
 * <pre>{@code
 * try (FlowPushSubscription jobs = client.openPushSubscription(
 *         PushSubscriptionOptions.builder(
 *                 ClaimDueOptions.builder("ship-order", "worker-1").build()).build())) {
 *     Runtime.getRuntime().addShutdownHook(new Thread(jobs::close));
 *     while (true) {
 *         jobs.nextBatch().forEach(job -> startJob(job));
 *     }
 * } catch (FlowPushClosedException done) {
 *     System.out.println("no more work for this worker");
 * }
 * }</pre>
 */
public final class FlowPushClosedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this for a closed subscription.
     *
     * @param message why there is no next batch
     */
    public FlowPushClosedException(String message) {
        super(message);
    }
}
