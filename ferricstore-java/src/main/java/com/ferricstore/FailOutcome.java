package com.ferricstore;

/**
 * The work cannot be done, and the Flow ends as failed. {@link Outcomes#fail(Object)} makes one.
 *
 * <pre>{@code
 * new FailOutcome(Map.of("reason", "no such address"), null, null);
 * }</pre>
 *
 * @param error what went wrong; it is kept with the Flow
 * @param payload a new payload; {@code null} keeps the present one
 * @param ttlMs keep the Flow this long from now, in milliseconds; {@code null} means the retention
 *     of its type, see {@link FlowPolicyOptions.Builder#retentionTtlMs(long)}
 */
public record FailOutcome(Object error, Object payload, Long ttlMs) implements Outcome {}
