package com.ferricstore;

/**
 * The native connection failed: the server could not be reached, did not answer in time, or closed
 * the connection.
 *
 * <p>{@link #delivery()} tells whether the command may have been carried out. The client itself
 * stays good: its next command connects again.
 *
 * <p>The client also throws this locally with {@link RequestDelivery#NOT_SENT} without closing the
 * shared connection, for example when a request exceeds the server-advertised {@code
 * limits.max_frame_bytes} (16 MiB by default, including the 24-byte frame header) or {@link
 * NativeTransportOptions.Builder#maxPendingRequests(int)} is reached.
 *
 * <pre>{@code
 * try {
 *     client.kv().incr("visits:today");
 * } catch (NativeProtocolException lost) {
 *     if (lost.delivery() == RequestDelivery.NOT_SENT) {
 *         client.kv().incr("visits:today"); // the first one never left, so nothing counts twice
 *     }
 * }
 * }</pre>
 */
public final class NativeProtocolException extends FerricStoreException
        implements RequestDeliveryFailure {
    private static final long serialVersionUID = 1L;

    /** Whether the command may have reached the server. */
    private final RequestDelivery delivery;

    /** Whether the request was refused locally because it exceeds the frame size limit. */
    private final boolean frameTooLarge;

    /**
     * Makes the exception for a failure after which the command may have been carried out.
     *
     * @param message what went wrong
     */
    public NativeProtocolException(String message) {
        this(message, null, RequestDelivery.UNKNOWN, false);
    }

    /**
     * Makes the exception for a failure after which the command may have been carried out.
     *
     * @param message what went wrong
     * @param cause the failure behind it
     */
    public NativeProtocolException(String message, Throwable cause) {
        this(message, cause, RequestDelivery.UNKNOWN, false);
    }

    private NativeProtocolException(
            String message, Throwable cause, RequestDelivery delivery, boolean frameTooLarge) {
        super(message, cause);
        this.delivery = delivery;
        this.frameTooLarge = frameTooLarge;
    }

    static NativeProtocolException notSent(String message) {
        return new NativeProtocolException(message, null, RequestDelivery.NOT_SENT, false);
    }

    static NativeProtocolException notSent(String message, Throwable cause) {
        return new NativeProtocolException(message, cause, RequestDelivery.NOT_SENT, false);
    }

    static NativeProtocolException frameTooLarge(String message) {
        return new NativeProtocolException(message, null, RequestDelivery.NOT_SENT, true);
    }

    static NativeProtocolException frameTooLarge(String message, Throwable cause) {
        return new NativeProtocolException(message, cause, RequestDelivery.NOT_SENT, true);
    }

    NativeProtocolException asNotSent() {
        return new NativeProtocolException(
                getMessage(), getCause(), RequestDelivery.NOT_SENT, frameTooLarge);
    }

    boolean isFrameTooLarge() {
        return frameTooLarge;
    }

    @Override
    public RequestDelivery delivery() {
        return delivery;
    }
}
