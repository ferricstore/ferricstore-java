package com.ferricstore;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * What the server said about itself when the connection was opened. The SDK uses it to choose the
 * fastest form of a command both sides know.
 *
 * <p>You rarely need this. It helps when you want to know, before a worker starts, whether the
 * server has a newer feature.
 *
 * <p>Prefer the partitions of this machine only where the server can:
 *
 * <pre>{@code
 * try (NativeExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388")) {
 *     boolean canPrefer = connection.negotiatedCapabilities().claimPreference();
 *     System.out.println("claims can prefer partitions: " + canPrefer);
 * }
 * }</pre>
 *
 * @param maxResponseBytes the largest answer the server sends
 * @param compactResponseCodecs the compact answer format the server offers for a command, by the
 *     command's number in the protocol
 * @param authRequired whether commands need a sign-in first
 * @param claimPreference whether claims can prefer partitions (ferricstore2 0.2.12 or newer)
 * @param claimStatePreference whether claims can prefer states (ferricstore2 0.2.18 or newer)
 * @param workerHeartbeat whether workers can send pool heartbeats (ferricstore2 0.2.18 or newer)
 * @param flowArchive whether the server supports S3 Flow archive commands and policy archive
 *     classes (ferricstore2 0.2.18 or newer)
 */
public record NegotiatedCapabilities(
        int maxResponseBytes,
        Map<Integer, String> compactResponseCodecs,
        boolean authRequired,
        /** Whether claims can prefer partitions ({@code ferricstore2} 0.2.12+). */
        boolean claimPreference,
        /** Whether claims can prefer states ({@code ferricstore2} 0.2.18+). */
        boolean claimStatePreference,
        /** Whether workers can send pool heartbeats ({@code ferricstore2} 0.2.18+). */
        boolean workerHeartbeat,
        /** Whether the server supports S3 Flow archive commands ({@code ferricstore2} 0.2.18+). */
        boolean flowArchive) {
    /**
     * Checks and copies the values, so a later change to your map has no effect.
     *
     * @throws IllegalArgumentException if {@code maxResponseBytes} is not positive
     */
    public NegotiatedCapabilities {
        if (maxResponseBytes <= 0) {
            throw new IllegalArgumentException("maxResponseBytes must be positive");
        }
        compactResponseCodecs =
                Collections.unmodifiableMap(new LinkedHashMap<>(compactResponseCodecs));
    }

    /**
     * Makes the description of a server whose claims cannot prefer partitions; useful in tests of
     * your own executor.
     *
     * <pre>{@code
     * NegotiatedCapabilities older = new NegotiatedCapabilities(16_777_216, Map.of(), false);
     * }</pre>
     *
     * @param maxResponseBytes the largest answer the server sends
     * @param compactResponseCodecs the compact answer format the server offers for a command, by
     *     the command's number in the protocol
     * @param authRequired whether commands need a sign-in first
     * @throws IllegalArgumentException if {@code maxResponseBytes} is not positive
     */
    public NegotiatedCapabilities(
            int maxResponseBytes,
            Map<Integer, String> compactResponseCodecs,
            boolean authRequired) {
        this(maxResponseBytes, compactResponseCodecs, authRequired, false, false, false, false);
    }

    /**
     * Makes the description of a server before ferricstore2 0.2.18; useful in tests of your own
     * executor.
     *
     * <pre>{@code
     * NegotiatedCapabilities v0212 =
     *         new NegotiatedCapabilities(16_777_216, Map.of(), false, true);
     * }</pre>
     *
     * @param maxResponseBytes the largest answer the server sends
     * @param compactResponseCodecs the compact answer format the server offers for a command, by
     *     the command's number in the protocol
     * @param authRequired whether commands need a sign-in first
     * @param claimPreference whether claims can prefer partitions
     * @throws IllegalArgumentException if {@code maxResponseBytes} is not positive
     */
    public NegotiatedCapabilities(
            int maxResponseBytes,
            Map<Integer, String> compactResponseCodecs,
            boolean authRequired,
            boolean claimPreference) {
        this(
                maxResponseBytes,
                compactResponseCodecs,
                authRequired,
                claimPreference,
                false,
                false,
                false);
    }

    /**
     * Tells whether the server can answer a command in a given compact format.
     *
     * <pre>{@code
     * try (NativeExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388")) {
     *     int flowClaimDue = 0x0203;
     *     connection.negotiatedCapabilities()
     *             .supportsCompactCodec(flowClaimDue, "flow_claim_jobs_v1");
     * }
     * }</pre>
     *
     * @param opcode the command's number in the native protocol
     * @param codec the name of the format
     * @return {@code true} if the server offers that format for that command
     */
    public boolean supportsCompactCodec(int opcode, String codec) {
        return codec != null && codec.equals(compactResponseCodecs.get(opcode));
    }
}
