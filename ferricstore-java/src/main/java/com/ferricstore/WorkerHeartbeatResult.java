package com.ferricstore;

import java.util.List;

/**
 * Answer to {@link FerricStoreClient#workerHeartbeat(WorkerHeartbeatOptions)} ({@code
 * FLOW.WORKER_HEARTBEAT}).
 *
 * <pre>{@code
 * WorkerHeartbeatResult beat = client.workerHeartbeat(
 *         new WorkerHeartbeatOptions("render", "gpu-1", List.of("anime", "photo")));
 * if (!beat.settling()) {
 *     System.out.println("assigned " + beat.assignedPartitions() + " of " + beat.workers());
 * }
 * }</pre>
 *
 * @param assignedPartitions partitions assigned to this worker, in the order it sent them
 * @param epoch monotonically increasing pool membership epoch; {@code 0} when the pool is empty
 * @param settling {@code true} while a newly started or elected leader may not yet have heard from
 *     every live worker
 * @param workers number of live workers currently registered in the pool
 */
public record WorkerHeartbeatResult(
        List<String> assignedPartitions, long epoch, boolean settling, long workers) {
    /** Defensively copies {@code assignedPartitions}. */
    public WorkerHeartbeatResult {
        assignedPartitions = ImmutableCopies.list(assignedPartitions);
    }
}
