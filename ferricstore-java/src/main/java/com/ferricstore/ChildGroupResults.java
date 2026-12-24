package com.ferricstore;

import java.util.List;

/**
 * How far a group of children is, and what each of them brought back. {@link
 * FerricStoreClient#childResults(String, String, String)} reads it.
 *
 * <p>The order goes on when all parcels are packed:
 *
 * <pre>{@code
 * ChildGroupResults parcels = client.childResults("order-1001", "customer-7", "parcels");
 * if (parcels != null) {
 *     System.out.println(parcels.summary().completed() + " of " + parcels.summary().total());
 *     parcels.children().forEach(parcel ->
 *             System.out.println(parcel.id() + ": " + parcel.status() + " " + parcel.result()));
 * }
 * }</pre>
 *
 * @param groupId the name of the group
 * @param waitMode what the parent waits for: {@code all}, {@code any} or {@code none}
 * @param resolved {@code success} or {@code failure} when the parent has gone on, otherwise {@code
 *     null}
 * @param summary how many children ended in which way
 * @param children every child, ordered by id
 */
public record ChildGroupResults(
        String groupId,
        String waitMode,
        String resolved,
        ChildGroupSummary summary,
        List<ChildResult> children) {
    /** Copies the list, so the result cannot change afterwards. */
    public ChildGroupResults {
        children = ImmutableCopies.list(children);
    }
}
