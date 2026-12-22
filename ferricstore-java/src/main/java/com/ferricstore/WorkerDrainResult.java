package com.ferricstore;

/**
 * What a worker's drain did.
 *
 * @param released how many Flows it handed back
 * @param timedOut whether it interrupted handlers that still ran when its time was up
 */
public record WorkerDrainResult(int released, boolean timedOut) {}
