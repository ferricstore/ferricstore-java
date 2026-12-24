package com.ferricstore;

import java.util.Objects;

/**
 * One Flow that could not be handed back. A lost claim is the usual reason, and then there is
 * nothing left to do.
 *
 * <pre>{@code
 * List<ClaimedItem> jobs = client.claimJobs(
 *         ClaimDueOptions.builder("encode-video", "gpu-1").limit(5).build());
 * for (ReleaseItemFailure refused : client.releaseMany(
 *         ReleaseManyOptions.builder(jobs).independent(true).build()).failures()) {
 *     System.err.println(refused.item().id() + ": " + refused.message());
 * }
 * }</pre>
 *
 * @param item the Flow you wanted to hand back
 * @param message what the server said
 */
public record ReleaseItemFailure(ClaimedItem item, String message) {
    /** Checks that the item is there. */
    public ReleaseItemFailure {
        Objects.requireNonNull(item, "item");
        Objects.requireNonNull(message, "message");
    }
}
