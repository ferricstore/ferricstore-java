package com.ferricstore;

import java.util.Map;

/**
 * A claimed Flow in its short form: its id and tokens, without the payload. {@link
 * FerricStoreClient#claimJobs(ClaimDueOptions)} returns these.
 *
 * <p>The ids are enough when the work itself is stored somewhere else:
 *
 * <pre>{@code
 * for (ClaimedItem job : client.claimJobs(
 *         ClaimDueOptions.builder("resize-photo", "worker-1").limit(10).build())) {
 *     System.out.println("resize the photo with id " + job.id());
 *     client.complete(CompleteOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
 *             .partitionKey(job.partitionKey())
 *             .build());
 * }
 * }</pre>
 *
 * @param id the Flow's name
 * @param leaseToken the token of your claim
 * @param fencingToken the number of your claim
 * @param partitionKey the partition the Flow is in
 * @param type the kind of work; empty after a plain claim, which does not carry it
 * @param state always {@code running} for a claimed Flow
 * @param runState the state it was claimed from; {@code null} unless {@link
 *     ClaimDueOptions.Builder#includeState(boolean)} was set
 * @param payload the input of the work; {@code null} after a claim
 * @param attributes its attributes; empty unless {@link
 *     ClaimDueOptions.Builder#includeAttributes(boolean)} was set
 */
public record ClaimedItem(
        String id,
        String leaseToken,
        long fencingToken,
        String partitionKey,
        String type,
        String state,
        String runState,
        Object payload,
        Map<String, Object> attributes)
        implements ClaimedFlow {
    /** Copies the attributes, so a later change to your map has no effect. */
    public ClaimedItem {
        attributes = ImmutableCopies.map(attributes);
    }

    /**
     * A claimed Flow without attributes.
     *
     * <pre>{@code
     * new ClaimedItem("order-1001", "worker-1:1700000000000:1", 1, "customer-7",
     *         "ship-order", "running", "packed", null);
     * }</pre>
     *
     * @param id the Flow's name
     * @param leaseToken the token of your claim
     * @param fencingToken the number of your claim
     * @param partitionKey the partition the Flow is in
     * @param type the kind of work
     * @param state {@code running} for a claimed Flow
     * @param runState the state it was claimed from
     * @param payload the input of the work
     */
    public ClaimedItem(
            String id,
            String leaseToken,
            long fencingToken,
            String partitionKey,
            String type,
            String state,
            String runState,
            Object payload) {
        this(id, leaseToken, fencingToken, partitionKey, type, state, runState, payload, Map.of());
    }

    /**
     * A claimed Flow with its tokens only, for example rebuilt from what you stored in your own
     * database.
     *
     * <pre>{@code
     * new ClaimedItem("order-1001", "worker-1:1700000000000:1", 1, "customer-7");
     * }</pre>
     *
     * @param id the Flow's name
     * @param leaseToken the token of your claim
     * @param fencingToken the number of your claim
     * @param partitionKey the partition the Flow is in
     */
    public ClaimedItem(String id, String leaseToken, long fencingToken, String partitionKey) {
        this(id, leaseToken, fencingToken, partitionKey, "", "running", null, null, Map.of());
    }
}
