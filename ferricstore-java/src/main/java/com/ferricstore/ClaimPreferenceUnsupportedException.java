package com.ferricstore;

/**
 * You asked to prefer some partitions or states in a claim, and this server cannot do that.
 *
 * <p>Preferring partitions requires {@code ferricstore2} 0.2.12 or newer; preferring states
 * requires {@code ferricstore2} 0.2.18 or newer. On the native protocol this is refused locally
 * before anything is sent; over HTTP an older server's refusal of {@code PREFER_STATES} is mapped
 * to this exception as well.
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

    /**
     * Makes the exception wrapping an older server's refusal.
     *
     * @param message what is not supported
     * @param cause the underlying server refusal
     */
    public ClaimPreferenceUnsupportedException(String message, Throwable cause) {
        super(message, cause);
    }
}
