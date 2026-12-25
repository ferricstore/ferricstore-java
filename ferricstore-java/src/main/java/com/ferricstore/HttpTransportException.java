package com.ferricstore;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * An HTTP request failed as a whole: the server could not be reached, the time ran out, the sign-in
 * was refused, or a gateway answered instead of the server.
 *
 * <p>Look at {@link #statusCode()} for the reason and at {@link #delivery()} for whether the
 * command may have been carried out.
 *
 * <pre>{@code
 * try {
 *     client.ping();
 * } catch (HttpTransportException failure) {
 *     if (failure.statusCode() == 401) {
 *         System.err.println("check the user name and password");
 *     } else if (failure.delivery() == RequestDelivery.UNKNOWN) {
 *         System.err.println("the command may have been carried out");
 *     }
 * }
 * }</pre>
 */
public final class HttpTransportException extends FerricStoreException
        implements RequestDeliveryFailure {
    private static final long serialVersionUID = 1L;

    /** The HTTP status, or 0 without an answer. */
    private final int statusCode;

    /** The short name of the error, or {@code null}. */
    private final String errorCode;

    /** Whether the failure is temporary. */
    private final boolean retryable;

    /** Whether nothing can have changed. */
    private final boolean safeToRetry;

    /** How long the server asked to wait, or {@code null} when it did not say. */
    private final Long retryAfterMs;

    private final transient Map<String, Object> raw;

    /** Whether the commands of the request may have been carried out. */
    private final RequestDelivery delivery;

    HttpTransportException(
            String message,
            int statusCode,
            String errorCode,
            boolean retryable,
            boolean safeToRetry,
            Long retryAfterMs,
            Map<String, Object> raw,
            Throwable cause) {
        this(
                message,
                statusCode,
                errorCode,
                retryable,
                safeToRetry,
                retryAfterMs,
                raw,
                cause,
                inferredDelivery(statusCode, errorCode, safeToRetry));
    }

    HttpTransportException(
            String message,
            int statusCode,
            String errorCode,
            boolean retryable,
            boolean safeToRetry,
            Long retryAfterMs,
            Map<String, Object> raw,
            Throwable cause,
            RequestDelivery delivery) {
        super(message, cause);
        this.statusCode = statusCode;
        this.errorCode = errorCode;
        this.retryable = retryable;
        this.safeToRetry = safeToRetry;
        this.retryAfterMs = retryAfterMs;
        this.raw = Collections.unmodifiableMap(new LinkedHashMap<>(raw));
        this.delivery = delivery;
    }

    /**
     * The HTTP status of the answer.
     *
     * @return a status such as 401 or 503, or 0 when no answer came
     */
    public int statusCode() {
        return statusCode;
    }

    /**
     * A short name for the kind of failure, such as {@code request_timeout}.
     *
     * @return the name, or {@code null} when there is none
     */
    public String errorCode() {
        return errorCode;
    }

    /**
     * Whether the same request can succeed later.
     *
     * @return {@code true} if the failure is known to be temporary; {@code false} also when that is
     *     not known
     */
    public boolean retryable() {
        return retryable;
    }

    /**
     * Whether it is certain that nothing was changed.
     *
     * @return {@code true} if sending the request again cannot do the work twice; {@code false}
     *     also when that is not known
     */
    public boolean safeToRetry() {
        return safeToRetry;
    }

    /**
     * How long the server asks you to wait before the next try.
     *
     * @return milliseconds, or {@code null} when it did not say
     */
    public Long retryAfterMs() {
        return retryAfterMs;
    }

    /**
     * Everything the server sent with the failure.
     *
     * @return the fields of the answer; empty when there were none
     */
    public Map<String, Object> raw() {
        return raw == null ? Map.of() : raw;
    }

    @Override
    public RequestDelivery delivery() {
        return delivery;
    }

    private static RequestDelivery inferredDelivery(
            int statusCode, String errorCode, boolean safeToRetry) {
        if (statusCode == 408 || "request_timeout".equals(errorCode)) {
            return RequestDelivery.UNKNOWN;
        }
        if (safeToRetry || definitelyRejectedStatus(statusCode)) {
            return RequestDelivery.REJECTED;
        }
        return RequestDelivery.UNKNOWN;
    }

    private static boolean definitelyRejectedStatus(int statusCode) {
        return switch (statusCode) {
            case 400, 401, 403, 404, 405, 406, 411, 413, 414, 415, 422, 426, 431 -> true;
            default -> false;
        };
    }
}
