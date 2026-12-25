package com.ferricstore;

/**
 * The handler's step is done, and the Flow goes to another state. {@link
 * Outcomes#transition(String)} makes a plain one; use the constructor to set a time.
 *
 * <p>Look again tomorrow:
 *
 * <pre>{@code
 * new TransitionOutcome("remind", null,
 *         System.currentTimeMillis() + Duration.ofDays(1).toMillis(), null);
 * }</pre>
 *
 * @param toState the next state
 * @param payload a new payload; {@code null} keeps the present one
 * @param runAtMs not to be claimed in the new state before this time, in milliseconds since 1970;
 *     {@code null} means now
 * @param priority a new priority, 0 to 2; {@code null} keeps the present one
 */
public record TransitionOutcome(String toState, Object payload, Long runAtMs, Long priority)
        implements Outcome {}
