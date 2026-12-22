package com.ferricstore;

import java.util.List;

/**
 * What {@link FerricStoreClient#releaseMany} did.
 *
 * @param released how many Flows the server took back
 * @param failures the items it rejected, in request order
 */
public record ReleaseManyResult(int released, List<ReleaseItemFailure> failures) {
    public ReleaseManyResult {
        failures = List.copyOf(failures);
    }
}
