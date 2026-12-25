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
 * The server refused an FQL1 query, and says what is wrong with it, where, and often how to fix it.
 *
 * <p>{@link #getMessage()} has all of that in one text, so logging it is enough while you write a
 * query. {@link #getCause()} is the plain answer of the transport.
 *
 * <pre>{@code
 * try {
 *     client.flowQuery("FROM runs WHERE state = 'failed' RETURN RECORDS", Map.of());
 * } catch (FlowQueryException mistake) {
 *     System.err.println(mistake.serverMessage());
 *     if (mistake.hint() != null) {
 *         System.err.println("Hint: " + mistake.hint());
 *     }
 * }
 * }</pre>
 *
 * @see FerricStoreClient#flowQuery(String, Map)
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

    /** The short name of the mistake. */
    private final String code;

    /** What the server said, without the other parts. */
    private final String serverMessage;

    /** A longer explanation, or {@code null}. */
    private final String detail;

    /** How to fix the query, or {@code null}. */
    private final String hint;

    /** Where the mistake is, or {@code null}. */
    private final FlowQueryErrorPosition position;

    private final transient Map<String, Object> context;

    /** Whether the same query can succeed later, or {@code null} when the server did not say. */
    private final Boolean retryable;

    /** Whether nothing can have changed, or {@code null} when the server did not say. */
    private final Boolean safeToRetry;

    /** How long the server asked to wait, or {@code null} when it did not say. */
    private final Long retryAfterMs;

    private final transient Map<String, Object> raw;

    /**
     * Makes the exception; the SDK does this from the server's answer. In your own code you need it
     * only for tests.
     *
     * @param code the short name of the mistake; {@code error} when blank
     * @param serverMessage what the server said
     * @param detail a longer explanation, or {@code null}
     * @param hint how to fix the query, or {@code null}
     * @param position where the mistake is, or {@code null}
     * @param context more facts about the mistake; {@code null} for none
     * @param retryable whether the same query can succeed later; {@code null} when unknown
     * @param safeToRetry whether nothing can have changed; {@code null} when unknown
     * @param retryAfterMs milliseconds to wait before the next try; {@code null} when unknown
     * @param raw everything the server sent; {@code null} for nothing
     * @param cause the failure of the transport, or {@code null}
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

    /**
     * The short name of the mistake, such as {@code unsupported_query_shape}. Use it when your
     * program has to tell mistakes apart.
     *
     * @return the name, or {@code error} when the server gave none
     */
    public String code() {
        return code;
    }

    /**
     * What the server said, without the place, detail and hint that {@link #getMessage()} adds.
     *
     * @return the message; empty when there was none
     */
    public String serverMessage() {
        return serverMessage;
    }

    /**
     * A longer explanation of the mistake.
     *
     * @return the explanation, or {@code null}
     */
    public String detail() {
        return detail;
    }

    /**
     * What to change in the query.
     *
     * @return the advice, or {@code null}
     */
    public String hint() {
        return hint;
    }

    /**
     * Where in the query the mistake is.
     *
     * @return the place, or {@code null} when the mistake has no single place
     */
    public FlowQueryErrorPosition position() {
        return position;
    }

    /**
     * More facts about the mistake, for example the names that would have been allowed.
     *
     * @return an unmodifiable map; empty when there are none
     */
    public Map<String, Object> context() {
        return context == null ? Map.of() : context;
    }

    /**
     * Whether the same query can succeed later.
     *
     * @return {@code true} or {@code false} as the server said it, or {@code null} when it did not
     *     say
     */
    public Boolean retryable() {
        return retryable;
    }

    /**
     * Whether nothing can have changed. Queries only read, so this matters little.
     *
     * @return {@code true} or {@code false} as the server said it, or {@code null} when it did not
     *     say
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

    /**
     * Everything the server sent with the refusal.
     *
     * @return an unmodifiable map; empty when there was nothing
     */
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
