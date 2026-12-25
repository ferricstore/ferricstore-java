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
 * @param ttlMs meant for how long to keep the Flow; <strong>the workers of this version ignore
 *     it</strong>. Set {@link FlowPolicyOptions.Builder#retentionTtlMs(long)} for the type instead
 */
public record CompleteOutcome(Object result, Object payload, Long ttlMs) implements Outcome {}
