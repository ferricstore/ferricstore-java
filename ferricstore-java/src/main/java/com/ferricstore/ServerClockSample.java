package com.ferricstore;

/**
 * A server wall-clock observation anchored to {@link System#nanoTime()}.
 *
 * @param serverNowMs estimated server epoch milliseconds at {@code monoNanos} (for HTTP {@code
 *     Date}, already shifted forward by +1,000 ms so {@code expiresAtMs - serverNowMs} applies a
 *     conservative -1,000 ms margin)
 * @param monoNanos monotonic {@link System#nanoTime()} reading when the sample was observed
 * @param exact {@code true} for millisecond-accurate server timestamps (such as {@code ACL RENEW}
 *     clock fields, {@code HELLO}/{@code STARTUP}, or Flow claim lease deadlines); {@code false}
 *     for second-granularity HTTP {@code Date} headers
 */
record ServerClockSample(long serverNowMs, long monoNanos, boolean exact) {}
