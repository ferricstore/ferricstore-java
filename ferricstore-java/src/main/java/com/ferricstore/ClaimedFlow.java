package com.ferricstore;

import java.util.Map;

/**
 * A Flow that you hold: what it is, and the two tokens that prove it is yours. {@link FlowRecord}
 * and {@link ClaimedItem} both are one.
 *
 * <p>Give both tokens back with every command about the Flow. Once your lease has ended and another
 * worker has it, the server refuses them.
 *
 * <p>Hold a long job for another minute, whichever way it was claimed:
 *
 * <pre>{@code
 * static void holdLonger(FerricStoreClient client, ClaimedFlow job) {
 *     client.extendLease(
 *             job.id(), job.leaseToken(), job.fencingToken(), 60_000, job.partitionKey());
 * }
 * }</pre>
 */
public interface ClaimedFlow {
    /**
     * The Flow's name.
     *
     * @return the id it was created with
     */
    String id();

    /**
     * Names your claim. The server takes changes only with the token of the newest claim.
     *
     * @return the token, or {@code null} when nobody holds the Flow
     */
    String leaseToken();

    /**
     * A number that goes up with every claim of this Flow. Pass it on to other systems you write
     * to, and they can refuse a worker that is behind.
     *
     * @return the number; 0 for a Flow that was never claimed
     */
    long fencingToken();

    /**
     * The partition the Flow is in. Commands about the Flow need it.
     *
     * @return the key it was created with, or the one the server chose, which starts with {@code
     *     __flow_auto__:}
     */
    String partitionKey();

    /**
     * The kind of work.
     *
     * @return the type; empty for a {@link ClaimedItem} of a plain {@link
     *     FerricStoreClient#claimJobs(ClaimDueOptions)}, which does not carry it
     */
    String type();

    /**
     * Where the Flow is now. For a Flow that somebody holds this is always {@code running}; {@link
     * #runState()} says which step it is at.
     *
     * @return the state
     */
    String state();

    /**
     * The state the Flow was claimed from, which is the step you have to do.
     *
     * @return the state, or {@code null} when it was not asked for or the Flow was never claimed
     */
    String runState();

    /**
     * The input of the work, decoded by the client's codec.
     *
     * @return the payload; {@code null} when there is none or it was not asked for
     */
    Object payload();

    /**
     * The facts stored with the Flow.
     *
     * @return names and values; text is undecoded {@code byte[]}. Empty when there are none or they
     *     were not asked for
     */
    Map<String, Object> attributes();
}
