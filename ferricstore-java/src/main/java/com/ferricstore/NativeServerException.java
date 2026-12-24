package com.ferricstore;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The server answered a command on the native connection with an error that has no exception class
 * of its own.
 *
 * <p>You also find it as the {@link #getCause()} of the more exact exceptions, where it holds
 * everything the server said.
 *
 * <pre>{@code
 * try {
 *     client.command("INCR", "customer:7:name");
 * } catch (NativeServerException refused) {
 *     System.err.println(refused.getMessage() + ", status " + refused.status());
 * }
 * }</pre>
 */
public final class NativeServerException extends FerricStoreException
        implements RequestDeliveryFailure {
    private static final long serialVersionUID = 1L;

    /** The status number of the answer. */
    private final int status;

    private final transient Object raw;

    /** Whether the server called the error temporary, or {@code null} when it did not say. */
    private final Boolean retryable;

    /** Whether the server is sure that nothing changed, or {@code null} when it did not say. */
    private final Boolean safeToRetry;

    /** How long the server asked to wait, or {@code null} when it did not say. */
    private final Long retryAfterMs;

    NativeServerException(int status, Object raw) {
        super(message(status, raw));
        this.status = status;
        this.raw = raw;
        Map<String, Object> fields = fields(raw);
        this.retryable = optionalBoolean(fields.get("retryable"));
        this.safeToRetry = optionalBoolean(fields.get("safe_to_retry"));
        this.retryAfterMs = optionalLong(fields.get("retry_after_ms"));
    }

    /**
     * The kind of error as the number the native protocol uses for it.
     *
     * @return the status number: 1 for an error in the command, 2 for a failed sign-in, 3 for a
     *     missing permission, 4 for a busy server, 5 for a server that sends you elsewhere, 6 for a
     *     request it cannot read
     */
    public int status() {
        return status;
    }

    /**
     * Everything the server sent with the error.
     *
     * @return the answer, undecoded; often a map with {@code code} and {@code message}
     */
    public Object raw() {
        return raw;
    }

    /**
     * Whether the same command can succeed later.
     *
     * @return {@code true} or {@code false} as the server said it, or {@code null} when it did not
     *     say
     */
    public Boolean retryable() {
        return retryable;
    }

    /**
     * Whether the server is sure that nothing was changed.
     *
     * @return {@code true} if sending the command again cannot do the work twice, or {@code null}
     *     when the server did not say
     */
    public Boolean safeToRetry() {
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

    @Override
    public RequestDelivery delivery() {
        if (knownRejectionStatus(status)
                || Boolean.TRUE.equals(safeToRetry)
                || knownRejectionCode(fields(raw))) {
            return RequestDelivery.REJECTED;
        }
        return RequestDelivery.UNKNOWN;
    }

    private static boolean knownRejectionStatus(int value) {
        return value == NativeProtocol.STATUS_AUTH
                || value == NativeProtocol.STATUS_NOPERM
                || value == NativeProtocol.STATUS_BUSY
                || value == NativeProtocol.STATUS_REROUTE
                || value == NativeProtocol.STATUS_BAD_REQUEST;
    }

    private static boolean knownRejectionCode(Map<String, Object> fields) {
        String code = text(fields.get("code"));
        if (code.isEmpty()) {
            code = text(fields.get("error_code"));
        }
        return switch (code) {
            case "auth",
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

    /** What the server said, without the status this exception's message starts with. */
    String serverMessage() {
        return said(raw);
    }

    private static String said(Object raw) {
        Object detail = fields(raw).get("message");
        return text(detail == null ? raw : detail);
    }

    private static String message(int status, Object raw) {
        String text = said(raw);
        return "FerricStore native " + statusName(status) + (text.isEmpty() ? "" : ": " + text);
    }

    private static String statusName(int status) {
        return switch (status) {
            case NativeProtocol.STATUS_ERROR -> "error";
            case NativeProtocol.STATUS_AUTH -> "authentication error";
            case NativeProtocol.STATUS_NOPERM -> "permission error";
            case NativeProtocol.STATUS_BUSY -> "busy";
            case NativeProtocol.STATUS_REROUTE -> "reroute";
            case NativeProtocol.STATUS_BAD_REQUEST -> "bad request";
            default -> "status " + status;
        };
    }

    private static Map<String, Object> fields(Object raw) {
        if (!(raw instanceof Map<?, ?> map)) {
            return Map.of();
        }
        Map<String, Object> result = new LinkedHashMap<>();
        map.forEach((key, value) -> result.put(text(key), value));
        return result;
    }

    private static Boolean optionalBoolean(Object value) {
        return value instanceof Boolean flag ? flag : null;
    }

    private static Long optionalLong(Object value) {
        return value instanceof Byte
                        || value instanceof Short
                        || value instanceof Integer
                        || value instanceof Long
                ? ((Number) value).longValue()
                : null;
    }

    private static String text(Object value) {
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return value == null ? "" : String.valueOf(value);
    }
}
