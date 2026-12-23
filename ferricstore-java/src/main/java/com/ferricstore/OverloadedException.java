package com.ferricstore;

/** The server refused a command because it is too busy; {@link #getCause()} is its answer. */
public class OverloadedException extends FerricStoreException implements RequestDeliveryFailure {
    private static final long serialVersionUID = 1L;

    public OverloadedException(String message, Throwable cause) {
        super(message, cause);
    }

    /** How long the server asks to wait before trying again; {@code null} when it did not say. */
    public Long retryAfterMs() {
        if (getCause() instanceof NativeServerException answer) {
            return answer.retryAfterMs();
        }
        return getCause() instanceof HttpCommandException answer ? answer.retryAfterMs() : null;
    }

    @Override
    public RequestDelivery delivery() {
        return getCause() instanceof RequestDeliveryFailure answer
                ? answer.delivery()
                : RequestDelivery.UNKNOWN;
    }
}
