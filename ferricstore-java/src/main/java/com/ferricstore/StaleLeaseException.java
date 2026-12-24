package com.ferricstore;

/**
 * Your claim on a Flow is gone: its lease ended, or another worker has it now. The change you asked
 * for was refused.
 *
 * <p>Stop working on that Flow and do not store its result somewhere else, because another worker
 * will do the work again. It is not a fault as such; it protects you from finishing a Flow twice.
 * When it happens often, claim with a longer lease or call {@link FerricStoreClient#extendLease}
 * while you work.
 *
 * <pre>{@code
 * for (ClaimedItem job : client.claimJobs(ClaimDueOptions.builder("encode-video", "gpu-1").build())) {
 *     try {
 *         client.extendLease(job.id(), job.leaseToken(), job.fencingToken(), 60_000, job.partitionKey());
 *     } catch (StaleLeaseException taken) {
 *         System.out.println(job.id() + " belongs to another worker now");
 *     }
 * }
 * }</pre>
 */
public class StaleLeaseException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this when the server refuses a claim.
     *
     * @param message what the server said
     * @param cause the server's answer
     */
    public StaleLeaseException(String message, Throwable cause) {
        super(message, cause);
    }
}
