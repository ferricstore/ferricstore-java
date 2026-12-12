package com.ferricstore;

/**
 * Thrown by {@link FlowPushSubscription#nextBatch()} after the caller closes the subscription and
 * all already-received batches have been drained.
 */
public final class FlowPushClosedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    public FlowPushClosedException(String message) {
        super(message);
    }
}
