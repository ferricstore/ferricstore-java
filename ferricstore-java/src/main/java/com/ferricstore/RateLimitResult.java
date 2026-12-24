package com.ferricstore;

import java.util.Map;

/**
 * The answer of a rate limiter: may this request go on, and if not, when is the next chance?
 *
 * <p>Tell a caller when to come back:
 *
 * <pre>{@code
 * RateLimitResult limit = client.ratelimitAdd("signup:203.0.113.7", 60_000, 5, 1);
 * if (!limit.allowed()) {
 *     System.out.println("Try again in " + limit.resetMs() + " ms");
 * }
 * }</pre>
 *
 * @param status {@code allowed} or {@code denied}
 * @param count what is used up in the current window
 * @param remaining how much is left in the current window
 * @param resetMs milliseconds until the window has moved on
 * @param allowed {@code true} if the request was counted and may go on
 * @param raw the plain answer of the server, under the key {@code response}
 */
public record RateLimitResult(
        String status,
        long count,
        long remaining,
        long resetMs,
        boolean allowed,
        Map<String, Object> raw) {
    /** Copies {@code raw}, so the result cannot change afterwards. */
    public RateLimitResult {
        raw = ImmutableCopies.map(raw);
    }
}
