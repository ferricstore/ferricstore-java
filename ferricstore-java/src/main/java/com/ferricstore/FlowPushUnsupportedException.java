package com.ferricstore;

/**
 * Thrown by {@link FerricStoreClient#openPushSubscription(PushSubscriptionOptions)} when the client
 * is not using a native TCP/TLS connection or the server did not advertise {@code
 * flow_push_batch_v1} in HELLO.
 */
public final class FlowPushUnsupportedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    public FlowPushUnsupportedException(String message) {
        super(message);
    }
}
