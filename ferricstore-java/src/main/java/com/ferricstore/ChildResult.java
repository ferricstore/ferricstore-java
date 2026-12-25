package com.ferricstore;

/**
 * What became of one child.
 *
 * <pre>{@code
 * for (ChildResult parcel : client.childResults("order-1001", "customer-7", "parcels").children()) {
 *     if (parcel.status().equals("failed")) {
 *         System.err.println(parcel.id() + ": " + parcel.error());
 *     }
 * }
 * }</pre>
 *
 * @param id the child's name
 * @param partitionKey the partition the child is in
 * @param status {@code running} until it has ended, then {@code completed}, {@code failed} or
 *     {@code cancelled}
 * @param result what the child was completed with, decoded; otherwise {@code null}
 * @param error what the child failed with, decoded; otherwise {@code null}
 */
public record ChildResult(
        String id, String partitionKey, String status, Object result, Object error) {}
