package com.ferricstore;

/**
 * You asked to prefer some partitions in a claim, and this server cannot do that. Nothing was sent.
 *
 * <p>ferricstore2 0.2.12 and newer can. Leave {@code preferPartitions} out for other servers; the
 * claim then takes work from all partitions alike. Over HTTP the server itself refuses such a
 * claim.
 *
 * <pre>{@code
 * ClaimDueOptions near = ClaimDueOptions.builder("ship-order", "worker-1")
 *         .partitionKey("ANY")
 *         .preferPartitions(List.of("customer-7"))
 *         .build();
 * try {
 *     client.claimJobs(near);
 * } catch (ClaimPreferenceUnsupportedException older) {
 *     client.claimJobs(ClaimDueOptions.builder("ship-order", "worker-1")
 *             .partitionKey("ANY")
 *             .build());
 * }
 * }</pre>
 */
public final class ClaimPreferenceUnsupportedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this before it sends such a claim.
     *
     * @param message what is not supported
     */
    public ClaimPreferenceUnsupportedException(String message) {
        super(message);
    }
}
