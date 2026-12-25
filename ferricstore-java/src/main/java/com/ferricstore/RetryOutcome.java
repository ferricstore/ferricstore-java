package com.ferricstore;

/**
 * The try failed, and the Flow is to be tried again. {@link Outcomes#retry(Object)} makes one.
 *
 * <p>The partner says when its limit ends (in a workflow):
 *
 * <pre>{@code
 * WorkflowHandler sync = job ->
 *         new RetryOutcome("rate limited", null, System.currentTimeMillis() + 30_000);
 * }</pre>
 *
 * @param error what went wrong; it is kept with the Flow
 * @param payload a new payload for the next try; {@code null} keeps the present one
 * @param runAtMs try again at this time, in milliseconds since 1970; {@code null} takes the wait of
 *     the type's policy. A {@link QueueWorker} ignores it in this version; a {@link WorkflowWorker}
 *     uses it
 */
public record RetryOutcome(Object error, Object payload, Long runAtMs) implements Outcome {}
