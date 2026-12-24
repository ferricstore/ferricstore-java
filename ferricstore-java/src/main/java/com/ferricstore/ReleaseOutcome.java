package com.ferricstore;

/**
 * The Flow goes back without counting a failed try, because this worker cannot do it now. Needs
 * ferricstore2 0.2.11 or newer.
 *
 * <p>A rate limit lasts for another half a minute:
 *
 * <pre>{@code
 * QueueHandler sync = job -> new ReleaseOutcome("rate limited", System.currentTimeMillis() + 30_000);
 * }</pre>
 *
 * @param reason why, kept in the history, 1 to 64 bytes; {@code null} for none
 * @param runAtMs not to be claimed before this time, in milliseconds since 1970; {@code null} means
 *     ready at once, also for this same worker
 */
public record ReleaseOutcome(String reason, Long runAtMs) implements Outcome {
    /**
     * Checks the values.
     *
     * @throws IllegalArgumentException if the reason is not 1 to 64 bytes long or the time is
     *     negative
     */
    public ReleaseOutcome {
        FlowReleases.requireReason(reason);
        FlowValidation.requireOptionalNonNegative(runAtMs, "runAtMs");
    }
}
