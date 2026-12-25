package com.ferricstore;

/**
 * One Flow of a batch that moves or cancels Flows: which one, and the tokens that prove you know
 * its present state.
 *
 * <p>Cancel two orders that nobody works on yet:
 *
 * <pre>{@code
 * client.cancelMany(CancelManyOptions.builder(List.of(
 *         new FencedItem("order-1001", 0, "customer-7"),
 *         new FencedItem("order-1002", 0, "customer-7"))).build());
 * }</pre>
 *
 * @param id the Flow
 * @param fencingToken its present fencing token; 0 for a Flow that was never claimed
 * @param leaseToken the token of the claim, when a worker holds the Flow; otherwise {@code null}
 * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
 *     without one
 */
public record FencedItem(String id, long fencingToken, String leaseToken, String partitionKey) {
    /**
     * A Flow that no worker holds.
     *
     * <pre>{@code
     * new FencedItem("order-1001", 0, "customer-7");
     * }</pre>
     *
     * @param id the Flow
     * @param fencingToken its present fencing token, from {@link FlowRecord#fencingToken()}; 0 for
     *     a Flow that was never claimed
     * @param partitionKey the partition of the Flow
     */
    public FencedItem(String id, long fencingToken, String partitionKey) {
        this(id, fencingToken, null, partitionKey);
    }
}
