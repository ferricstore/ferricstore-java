package com.ferricstore;

/**
 * The server is too busy for this command right now and did not carry it out. Wait a moment and
 * send it again.
 *
 * <p>A native client has then waited and tried twice more by itself, when the server said that this
 * is safe; an HTTP client has not. Wait at least {@link #retryAfterMs()}, and longer after each new
 * refusal. {@link #getCause()} is the server's own answer.
 *
 * <pre>{@code
 * try {
 *     client.create(CreateOptions.builder("order-1001", "ship-order").build());
 * } catch (OverloadedException busy) {
 *     long wait = busy.retryAfterMs() == null ? 1_000 : busy.retryAfterMs();
 *     System.out.println("try again in " + wait + " ms");
 * }
 * }</pre>
 */
public class OverloadedException extends FerricStoreException implements RequestDeliveryFailure {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this when the server says it is busy.
     *
     * @param message what the server said
     * @param cause the server's answer
     */
    public OverloadedException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * How long the server asks you to wait before the next try.
     *
     * @return milliseconds, or {@code null} when the server did not say
     */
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
