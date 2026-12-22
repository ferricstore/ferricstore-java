package com.ferricstore;

/**
 * Hands the Flow back with no attempt spent. Needs {@code ferricstore2} 0.2.11 or newer.
 *
 * @param reason kept in the Flow's history, 1 to 64 bytes; {@code null} for none
 * @param runAtMs when the Flow is due again; {@code null} means now
 */
public record ReleaseOutcome(String reason, Long runAtMs) implements Outcome {
    public ReleaseOutcome {
        FlowReleases.requireReason(reason);
        FlowValidation.requireOptionalNonNegative(runAtMs, "runAtMs");
    }
}
