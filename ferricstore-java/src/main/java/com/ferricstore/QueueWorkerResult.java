package com.ferricstore;

/**
 * What one poll of a queue worker did.
 *
 * @param released how many Flows their handlers handed back; a drain counts its own in {@link
 *     WorkerDrainResult}
 */
public record QueueWorkerResult(int claimed, int completed, int retried, int failed, int released) {
    public QueueWorkerResult(int claimed, int completed, int retried, int failed) {
        this(claimed, completed, retried, failed, 0);
    }
}
