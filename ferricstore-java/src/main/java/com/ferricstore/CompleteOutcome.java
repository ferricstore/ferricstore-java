package com.ferricstore;

/**
 * The work is done, and the Flow ends successfully. {@link Outcomes#complete(Object)} makes one.
 *
 * <pre>{@code
 * new CompleteOutcome(Map.of("tracking", "NP-771"), null, null);
 * }</pre>
 *
 * @param result what came out; {@code null} for none
 * @param payload a new payload; {@code null} keeps the present one
 * @param ttlMs keep the Flow this long from now, in milliseconds; {@code null} means the retention
 *     of its type, see {@link FlowPolicyOptions.Builder#retentionTtlMs(long)}
 */
public record CompleteOutcome(Object result, Object payload, Long ttlMs) implements Outcome {}
