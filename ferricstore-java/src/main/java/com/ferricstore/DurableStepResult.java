package com.ferricstore;

import java.util.Objects;

/**
 * What a step brought, and the Flow with its new tokens.
 *
 * <pre>{@code
 * for (FlowRecord order : client.claimDue(
 *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
 *     DurableStepResult<String> charge = client.step(
 *             order, "charge:v1", () -> "receipt-" + order.id(), "charged", String.class);
 *     if (charge.replayed()) {
 *         System.out.println("charged by an earlier try: " + charge.result());
 *     }
 *     client.complete(CompleteOptions.builder(charge.job().id(),
 *                     charge.job().leaseToken(), charge.job().fencingToken())
 *             .partitionKey(charge.job().partitionKey())
 *             .build());
 * }
 * }</pre>
 *
 * @param job the Flow with new tokens. <strong>Use it for the next command</strong>; the old tokens
 *     are worth nothing any more
 * @param result what the work brought. It has been through the codec, so it looks the same the
 *     first time and when it is read back
 * @param replayed {@code true} when the result was stored by an earlier try and the work was not
 *     done again
 * @param <T> the class of the result
 */
public record DurableStepResult<T>(ClaimedItem job, T result, boolean replayed) {
    /** Checks that the Flow is there. */
    public DurableStepResult {
        Objects.requireNonNull(job, "job");
    }
}
