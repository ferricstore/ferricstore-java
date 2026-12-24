package com.ferricstore;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Structured error returned by FerricStore for {@code FLOW.QUERY} or {@code FLOW.QUERY.INDEXES}.
 *
 * <p>{@link #getMessage()} always includes the server headline message and error {@link #code()},
 * along with {@link #position()}, {@link #detail()}, and {@link #hint()} when provided by the
 * server. {@link #getCause()} retains the underlying transport failure ({@link
 * NativeServerException} over TCP/TLS or {@link HttpCommandException} over HTTP/HTTPS).
 */
public final class FlowQueryException extends FerricStoreException
        implements RequestDeliveryFailure {
    private static final long serialVersionUID = 1L;
    private static final int MAX_NORMALIZE_DEPTH = 16;
    private static final Set<String> NON_QUERY_CODES =
            Set.of(
                    "auth",
                    "unauthenticated",
                    "unauthorized",
                    "noperm",
                    "forbidden",
                    "busy",
                    "overloaded",
                    "reroute",
                    "upstream_error");
    private static final Set<String> GENERIC_CODES =
            Set.of("error", "bad_request", "invalid_command", "invalid_request", "not_found");

    private final String code;
    private final String serverMessage;
    private final String detail;
    private final String hint;
    private final FlowQueryErrorPosition position;
    private final transient Map<String, Object> context;
    private final Boolean retryable;
    private final Boolean safeToRetry;
    private final Long retryAfterMs;
    private final transient Map<String, Object> raw;

    /**
     * Creates a structured Flow query exception.
     *
     * @param code structured server error code (defaults to {@code "error"} if blank)
     * @param serverMessage headline message returned by the server
     * @param detail optional diagnostic explanation; {@code null} when absent
     * @param hint optional actionable hint; {@code null} when absent
     * @param position optional query location; {@code null} when absent
     * @param context optional structured diagnostic context; empty when {@code null}
     * @param retryable whether the server marked the error retryable; {@code null} when unspecified
     * @param safeToRetry whether the server marked the error safe to retry; {@code null} when
     *     unspecified
     * @param retryAfterMs server-suggested retry delay in milliseconds; {@code null} when
     *     unspecified
     * @param raw optional raw server error payload; empty when {@code null}
     * @param cause underlying transport failure, if any
     */
    public FlowQueryException(
            String code,
            String serverMessage,
            String detail,
            String hint,
            FlowQueryErrorPosition position,
            Map<String, Object> context,
            Boolean retryable,
            Boolean safeToRetry,
            Long retryAfterMs,
            Map<String, Object> raw,
            Throwable cause) {
        super(
                formatMessage(
                        normalizedCode(code),
                        normalizedMessage(serverMessage),
                        position,
                        optionalText(detail),
                        optionalText(hint)),
                cause);
        this.code = normalizedCode(code);
        this.serverMessage = normalizedMessage(serverMessage);
        this.detail = optionalText(detail);
        this.hint = optionalText(hint);
        this.position = position;
        this.context = normalizeMap(context, 0);
        this.retryable = retryable;
        this.safeToRetry = safeToRetry;
        this.retryAfterMs = retryAfterMs;
        this.raw = normalizeMap(raw, 0);
    }

    /** Structured server error code such as {@code unsupported_query_shape}. */
    public String code() {
        return code;
    }

    /** Headline error message returned by the server without SDK formatting. */
    public String serverMessage() {
        return serverMessage;
    }

    /** Detailed diagnostic explanation from the server, or {@code null} when absent. */
    public String detail() {
        return detail;
    }

    /** Actionable suggestion for fixing the query, or {@code null} when absent. */
    public String hint() {
        return hint;
    }

    /** Source position in the FQL1 query string, or {@code null} when absent. */
    public FlowQueryErrorPosition position() {
        return position;
    }

    /** Unmodifiable structured diagnostic context map; empty when absent. */
    public Map<String, Object> context() {
        return context == null ? Map.of() : context;
    }

    /** Whether the server marked the query error retryable, or {@code null} when unspecified. */
    public Boolean retryable() {
        return retryable;
    }

    /**
     * Whether the server marked the query error safe to retry, or {@code null} when unspecified.
     */
    public Boolean safeToRetry() {
        return safeToRetry;
    }

    /** Server-suggested retry delay in milliseconds, or {@code null} when unspecified. */
    public Long retryAfterMs() {
        return retryAfterMs;
    }

    /** Unmodifiable normalized server error payload map; empty when absent. */
    public Map<String, Object> raw() {
        return raw == null ? Map.of() : raw;
    }

    @Override
    public RequestDelivery delivery() {
        if (Boolean.TRUE.equals(safeToRetry)) {
            return RequestDelivery.REJECTED;
        }
        return getCause() instanceof RequestDeliveryFailure answer
                ? answer.delivery()
                : RequestDelivery.UNKNOWN;
    }

    static RuntimeException translate(RuntimeException error) {
        FlowQueryException decoded = decode(error);
        return decoded == null ? error : decoded;
    }

    static Throwable translateThrowable(Throwable error) {
        FlowQueryException decoded = decode(error);
        return decoded == null ? error : decoded;
    }

    static FlowQueryException decode(Throwable error) {
        if (error instanceof FlowQueryException existing) {
            return existing;
        }
        if (error instanceof NativeServerException nativeError) {
            return fromNative(nativeError, false);
        }
        if (error instanceof HttpCommandException httpError) {
            return fromHttp(httpError, false);
        }
        if (error instanceof FerricStoreException) {
            boolean overloaded = error instanceof OverloadedException;
            Throwable cause = error.getCause();
            if (cause instanceof NativeServerException nativeError) {
                return fromNative(nativeError, overloaded);
            }
            if (cause instanceof HttpCommandException httpError) {
                return fromHttp(httpError, overloaded);
            }
        }
        return null;
    }

    private static FlowQueryException fromNative(
            NativeServerException nativeError, boolean overloaded) {
        Map<String, Object> payload = extractPayloadMap(nativeError.raw());
        String code =
                firstNonBlank(
                        optionalText(payload.get("code")), optionalText(payload.get("error_code")));
        String serverMessage =
                firstNonBlank(
                        optionalText(payload.get("message")),
                        optionalText(nativeError.serverMessage()));
        return buildIfQueryError(
                payload,
                code,
                serverMessage,
                optionalBoolean(payload.get("retryable"), nativeError.retryable()),
                optionalBoolean(payload.get("safe_to_retry"), nativeError.safeToRetry()),
                optionalLong(payload.get("retry_after_ms"), nativeError.retryAfterMs()),
                overloaded,
                nativeError);
    }

    private static FlowQueryException fromHttp(HttpCommandException httpError, boolean overloaded) {
        Map<String, Object> payload = extractPayloadMap(httpError.raw());
        String code =
                firstNonBlank(
                        optionalText(payload.get("code")),
                        optionalText(payload.get("error_code")),
                        optionalText(httpError.errorCode()));
        String serverMessage =
                firstNonBlank(
                        optionalText(payload.get("message")), optionalText(httpError.getMessage()));
        Boolean retryable =
                payload.containsKey("retryable")
                        ? optionalBoolean(payload.get("retryable"), null)
                        : trueOrUnknown(httpError.retryable());
        Boolean safeToRetry =
                payload.containsKey("safe_to_retry")
                        ? optionalBoolean(payload.get("safe_to_retry"), null)
                        : trueOrUnknown(httpError.safeToRetry());
        Long retryAfterMs = optionalLong(payload.get("retry_after_ms"), httpError.retryAfterMs());
        return buildIfQueryError(
                payload,
                code,
                serverMessage,
                retryable,
                safeToRetry,
                retryAfterMs,
                overloaded,
                httpError);
    }

    private static FlowQueryException buildIfQueryError(
            Map<String, Object> payload,
            String code,
            String serverMessage,
            Boolean retryable,
            Boolean safeToRetry,
            Long retryAfterMs,
            boolean overloaded,
            FerricStoreException cause) {
        String detail = optionalText(payload.get("detail"));
        String hint = optionalText(payload.get("hint"));
        FlowQueryErrorPosition position = parsePosition(payload.get("position"));
        Map<String, Object> context =
                payload.get("context") instanceof Map<?, ?> contextMap
                        ? normalizeMap(contextMap, 0)
                        : Map.of();

        boolean hasStructuredDiagnostics =
                detail != null || hint != null || position != null || !context.isEmpty();
        boolean hasSpecificQueryCode = isSpecificQueryCode(code);
        boolean looksLikeQueryMessage = looksLikeQueryMessage(serverMessage);

        if (!hasStructuredDiagnostics && !hasSpecificQueryCode) {
            if (overloaded || !looksLikeQueryMessage) {
                return null;
            }
            if (code != null && NON_QUERY_CODES.contains(code.toLowerCase(Locale.ROOT))) {
                return null;
            }
        }

        return new FlowQueryException(
                code,
                serverMessage,
                detail,
                hint,
                position,
                context,
                retryable,
                safeToRetry,
                retryAfterMs,
                payload,
                cause);
    }

    private static Map<String, Object> extractPayloadMap(Object rawValue) {
        if (!(rawValue instanceof Map<?, ?> map)) {
            return Map.of();
        }
        Map<String, Object> normalized = normalizeMap(map, 0);
        Object nested = normalized.get("error");
        if (nested instanceof Map<?, ?> nestedMap && !hasDiagnosticFields(normalized)) {
            return normalizeMap(nestedMap, 0);
        }
        return normalized;
    }

    private static boolean hasDiagnosticFields(Map<String, Object> map) {
        return map.containsKey("code")
                || map.containsKey("error_code")
                || map.containsKey("message")
                || map.containsKey("detail")
                || map.containsKey("hint")
                || map.containsKey("position")
                || map.containsKey("context");
    }

    private static boolean isSpecificQueryCode(String code) {
        if (code == null || code.isBlank()) {
            return false;
        }
        String lower = code.toLowerCase(Locale.ROOT);
        return !NON_QUERY_CODES.contains(lower) && !GENERIC_CODES.contains(lower);
    }

    private static boolean looksLikeQueryMessage(String message) {
        if (message == null || message.isBlank()) {
            return false;
        }
        String lower = message.toLowerCase(Locale.ROOT);
        return lower.contains("fql")
                || lower.contains("flow query")
                || lower.contains("query index");
    }

    private static FlowQueryErrorPosition parsePosition(Object value) {
        if (!(value instanceof Map<?, ?> map)) {
            return null;
        }
        Map<String, Object> fields = normalizeMap(map, 0);
        Integer byteOffset = optionalPositiveInt(fields.get("byte"));
        Integer line = optionalPositiveInt(fields.get("line"));
        Integer column = optionalPositiveInt(fields.get("column"));
        if (byteOffset == null || line == null || column == null) {
            return null;
        }
        return new FlowQueryErrorPosition(byteOffset, line, column);
    }

    private static String formatMessage(
            String code,
            String serverMessage,
            FlowQueryErrorPosition position,
            String detail,
            String hint) {
        StringBuilder out = new StringBuilder(256);
        if (serverMessage.isEmpty()) {
            out.append("Flow query failed");
        } else {
            out.append(serverMessage);
        }
        out.append(" [").append(code).append(']');
        if (position != null) {
            out.append(" at line ")
                    .append(position.line())
                    .append(", column ")
                    .append(position.column())
                    .append(", byte ")
                    .append(position.byteOffset());
        }
        if (detail != null) {
            out.append(" — ").append(detail);
            if (hint != null) {
                out.append(" Hint: ").append(hint);
            }
        } else if (hint != null) {
            out.append(" — Hint: ").append(hint);
        }
        return out.toString();
    }

    private static String normalizedCode(String code) {
        String text = optionalText(code);
        return text == null ? "error" : text;
    }

    private static String normalizedMessage(String serverMessage) {
        return serverMessage == null ? "" : serverMessage;
    }

    private static String firstNonBlank(String... candidates) {
        for (String candidate : candidates) {
            if (candidate != null && !candidate.isBlank()) {
                return candidate;
            }
        }
        return null;
    }

    private static String optionalText(Object value) {
        if (value == null) {
            return null;
        }
        String text;
        if (value instanceof String string) {
            text = string;
        } else if (value instanceof byte[] bytes) {
            text = new String(bytes, StandardCharsets.UTF_8);
        } else {
            return null;
        }
        return text.isBlank() ? null : text;
    }

    private static Boolean optionalBoolean(Object value, Boolean fallback) {
        return value instanceof Boolean flag ? flag : fallback;
    }

    /** An HTTP failure says only {@code true}; {@code false} may mean it did not say. */
    private static Boolean trueOrUnknown(boolean flag) {
        return flag ? Boolean.TRUE : null;
    }

    private static Long optionalLong(Object value, Long fallback) {
        if (value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long) {
            return ((Number) value).longValue();
        }
        return fallback;
    }

    private static Integer optionalPositiveInt(Object value) {
        if (!(value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long)) {
            return null;
        }
        long parsed = ((Number) value).longValue();
        return parsed >= 1 && parsed <= Integer.MAX_VALUE ? (int) parsed : null;
    }

    private static Map<String, Object> normalizeMap(Map<?, ?> source, int depth) {
        if (source == null || source.isEmpty() || depth > MAX_NORMALIZE_DEPTH) {
            return Map.of();
        }
        Map<String, Object> copy = new LinkedHashMap<>();
        source.forEach((key, value) -> copy.put(keyText(key), normalizeValue(value, depth + 1)));
        return Collections.unmodifiableMap(copy);
    }

    private static Object normalizeValue(Object value, int depth) {
        if (value == null) {
            return null;
        }
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        if (depth > MAX_NORMALIZE_DEPTH) {
            return value;
        }
        if (value instanceof Map<?, ?> map) {
            return normalizeMap(map, depth);
        }
        if (value instanceof List<?> list) {
            if (list.isEmpty()) {
                return List.of();
            }
            List<Object> copy = new ArrayList<>(list.size());
            for (Object item : list) {
                copy.add(normalizeValue(item, depth + 1));
            }
            return Collections.unmodifiableList(copy);
        }
        return value;
    }

    private static String keyText(Object key) {
        if (key instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return key == null ? "" : String.valueOf(key);
    }
}
