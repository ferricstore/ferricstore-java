package com.ferricstore;

/**
 * The answer of {@link FerricStoreClient#fetchOrCompute(String, long, String)}: either the stored
 * value, or the task to compute it.
 *
 * <pre>{@code
 * FetchOrComputeResult report = client.fetchOrCompute("report:2030-04", 60_000, null);
 * if (report.shouldCompute()) {
 *     client.fetchOrComputeResult(
 *             "report:2030-04", report.ownershipToken(), "42 orders", 3_600_000);
 * }
 * }</pre>
 *
 * @param status {@code hit} or {@code compute}
 * @param value the stored value, decoded by the client's codec; {@code null} when you have to
 *     compute it
 * @param computeHint the hint given with the call, or empty when there was none; {@code null} on a
 *     hit
 * @param ownershipToken proves that computing is your task; give it back with the result. {@code
 *     null} on a hit
 * @param hit {@code true} if {@code value} holds the stored value
 * @param shouldCompute {@code true} if you were chosen to compute the value
 */
public record FetchOrComputeResult(
        String status,
        Object value,
        String computeHint,
        Object ownershipToken,
        boolean hit,
        boolean shouldCompute) {}
