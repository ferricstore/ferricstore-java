package com.ferricstore;

import java.util.List;

/**
 * Answer to {@link FerricStoreClient#listWorkers(String)} ({@code FLOW.WORKERS}).
 *
 * <pre>{@code
 * WorkerPoolList pool = client.listWorkers("render");
 * System.out.println(pool.count() + " live workers, epoch=" + pool.epoch());
 * }</pre>
 *
 * @param count total number of live workers in the pool (may exceed {@code workers.size()} when a
 *     {@code limit} was applied)
 * @param epoch monotonically increasing pool membership epoch; {@code 0} while the pool is empty
 * @param settling {@code true} while a newly started or elected leader may not yet have heard from
 *     every live worker
 * @param workers live workers in name order, up to the requested limit
 */
public record WorkerPoolList(
        long count, long epoch, boolean settling, List<PoolWorkerInfo> workers) {
    /** Defensively copies {@code workers}. */
    public WorkerPoolList {
        workers = ImmutableCopies.list(workers);
    }
}
