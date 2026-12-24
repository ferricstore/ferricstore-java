package com.ferricstore;

/**
 * The native connection failed: the server could not be reached, did not answer in time, or closed
 * the connection.
 *
 * <p>{@link #delivery()} tells whether the command may have been carried out. <strong>A client
 * whose connection was lost does not connect again by itself</strong>: every later command fails
 * with "native connection is closed". Close that client and connect a new one.
 *
 * <pre>{@code
 * FerricStoreClient orders = FerricStoreClient.connect("ferric://127.0.0.1:6388");
 * try {
 *     orders.ping();
 * } catch (NativeProtocolException lost) {
 *     orders.close();
 *     orders = FerricStoreClient.connect("ferric://127.0.0.1:6388");
 * }
 * }</pre>
 */
public final class NativeProtocolException extends FerricStoreException
        implements RequestDeliveryFailure {
    private static final long serialVersionUID = 1L;

    /** Whether the command may have reached the server. */
    private final RequestDelivery delivery;

    /**
     * Makes the exception for a failure after which the command may have been carried out.
     *
     * @param message what went wrong
     */
    public NativeProtocolException(String message) {
        this(message, null, RequestDelivery.UNKNOWN);
    }

    /**
     * Makes the exception for a failure after which the command may have been carried out.
     *
     * @param message what went wrong
     * @param cause the failure behind it
     */
    public NativeProtocolException(String message, Throwable cause) {
        this(message, cause, RequestDelivery.UNKNOWN);
    }

    private NativeProtocolException(String message, Throwable cause, RequestDelivery delivery) {
        super(message, cause);
        this.delivery = delivery;
    }

    static NativeProtocolException notSent(String message) {
        return new NativeProtocolException(message, null, RequestDelivery.NOT_SENT);
    }

    static NativeProtocolException notSent(String message, Throwable cause) {
        return new NativeProtocolException(message, cause, RequestDelivery.NOT_SENT);
    }

    NativeProtocolException asNotSent() {
        return new NativeProtocolException(getMessage(), getCause(), RequestDelivery.NOT_SENT);
    }

    @Override
    public RequestDelivery delivery() {
        return delivery;
    }
}
