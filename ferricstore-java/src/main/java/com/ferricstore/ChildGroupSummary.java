package com.ferricstore;

/**
 * The children of a group, counted by how they ended.
 *
 * <pre>{@code
 * ChildGroupSummary counts = client.childResults("order-1001", "customer-7", "parcels").summary();
 * long open = counts.total() - counts.completed() - counts.failed() - counts.cancelled();
 * System.out.println(open + " parcels are still being packed");
 * }</pre>
 *
 * @param total how many children the group has
 * @param completed how many ended well
 * @param failed how many ended as failed
 * @param cancelled how many were cancelled
 */
public record ChildGroupSummary(long total, long completed, long failed, long cancelled) {}
