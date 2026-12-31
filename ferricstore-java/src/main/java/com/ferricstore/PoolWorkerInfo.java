package com.ferricstore;

/**
 * One live worker returned by {@link FerricStoreClient#listWorkers(String)} ({@code FLOW.WORKERS}).
 *
 * <pre>{@code
 * for (PoolWorkerInfo info : client.listWorkers("render").workers()) {
 *     System.out.println(info.worker() + " owns " + info.assigned() + " partitions");
 * }
 * }</pre>
 *
 * @param worker the worker's name in the pool
 * @param expiresInMs milliseconds remaining until this worker expires without another heartbeat
 * @param assigned number of partitions currently assigned to this worker
 */
public record PoolWorkerInfo(String worker, long expiresInMs, long assigned) {}
