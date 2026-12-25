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
 * @param ttlMs meant for how long to keep the Flow; <strong>the workers of this version ignore
 *     it</strong>. Set {@link FlowPolicyOptions.Builder#retentionTtlMs(long)} for the type instead
 */
public record FailOutcome(Object error, Object payload, Long ttlMs) implements Outcome {}
