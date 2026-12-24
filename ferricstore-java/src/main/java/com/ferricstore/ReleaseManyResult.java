package com.ferricstore;

import java.util.List;

/**
 * How many Flows were handed back, and which were refused.
 *
 * <pre>{@code
 * List<ClaimedItem> jobs = client.claimJobs(
 *         ClaimDueOptions.builder("encode-video", "gpu-1").limit(5).build());
 * ReleaseManyResult back = client.releaseMany(
 *         ReleaseManyOptions.builder(jobs).independent(true).build());
 * System.out.println(back.released() + " handed back, " + back.failures().size() + " refused");
 * }</pre>
 *
 * @param released how many were handed back
 * @param failures the refused ones, each with the reason; empty when all went well
 */
public record ReleaseManyResult(int released, List<ReleaseItemFailure> failures) {
    /** Copies the list, so the result cannot change afterwards. */
    public ReleaseManyResult {
        failures = List.copyOf(failures);
    }
}
