package com.ferricstore;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The server answered a command over HTTP with an error that has no exception class of its own.
 *
 * <p>You also find it as the {@link #getCause()} of the more exact exceptions, where it holds
 * everything the server said. When no command was carried out at all, for example because of a
 * wrong password, you get an {@link HttpTransportException} instead.
 *
 * <pre>{@code
 * try {
 *     client.command("INCR", "customer:7:name");
 * } catch (HttpCommandException refused) {
 *     System.err.println(refused.errorCode() + ": " + refused.getMessage());
 * }
 * }</pre>
 */
public final class HttpCommandException extends FerricStoreException
        implements RequestDeliveryFailure {
    private static final long serialVersionUID = 1L;

    /** The short name of the error, or {@code null}. */
    private final String errorCode;

    /** Whether the server called the error temporary. */
    private final boolean retryable;

    /** Whether the server is sure that nothing changed. */
    private final boolean safeToRetry;

    /** How long the server asked to wait, or {@code null} when it did not say. */
    private final Long retryAfterMs;

    private final transient Map<String, Object> raw;

    HttpCommandException(
            String message,
            String errorCode,
            boolean retryable,
            boolean safeToRetry,
            Long retryAfterMs,
            Map<String, Object> raw) {
        super(message);
        this.errorCode = errorCode;
        this.retryable = retryable;
        this.safeToRetry = safeToRetry;
        this.retryAfterMs = retryAfterMs;
        this.raw = Collections.unmodifiableMap(new LinkedHashMap<>(raw));
    }

    /**
     * A short name for the kind of error, such as {@code noperm} or {@code bad_request}.
     *
     * @return the name, or {@code null} when the server gave none
     */
    public String errorCode() {
        return errorCode;
    }

    /**
     * Whether the same command can succeed later.
     *
     * @return {@code true} if the server said so; {@code false} also when it did not say
     */
    public boolean retryable() {
        return retryable;
    }

    /**
     * Whether the server is sure that nothing was changed.
     *
     * @return {@code true} if sending the command again cannot do the work twice; {@code false}
     *     also when the server did not say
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
     * Everything the server sent with the error.
     *
     * @return the fields of the answer; empty when there were none
     */
    public Map<String, Object> raw() {
        return raw == null ? Map.of() : raw;
    }

    @Override
    public RequestDelivery delivery() {
        if (safeToRetry || knownRejectionCode(errorCode)) {
            return RequestDelivery.REJECTED;
        }
        return RequestDelivery.UNKNOWN;
    }

    private static boolean knownRejectionCode(String code) {
        return switch (code == null ? "" : code) {
            case "auth",
                    "unauthenticated",
                    "unauthorized",
                    "noperm",
                    "forbidden",
                    "bad_request",
                    "invalid_command",
                    "invalid_request",
                    "not_found",
                    "flow_not_found",
                    "stale_lease",
                    "wrong_state",
                    "conflict",
                    "request_too_large" ->
                    true;
            default -> false;
        };
    }
}
