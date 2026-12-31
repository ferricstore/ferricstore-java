package com.ferricstore;

import java.util.Map;

/**
 * Decoded view of a Flow type policy returned by {@link FerricStoreClient#policyGet(String,
 * String)} or {@link FerricStoreClient#installPolicy(String, FlowPolicyOptions)}.
 *
 * <pre>{@code
 * FlowPolicy policy = FlowPolicy.from(client.policyGet("invoice", null));
 * System.out.println("archive class: " + policy.archive());
 * }</pre>
 *
 * @param type the Flow type
 * @param state the state when fetched with a state scope, or {@code null} for the whole type
 * @param generation monotonic policy generation; {@code 0} when no custom policy has been set
 * @param archive S3 archive class name ({@code ferricstore2} 0.2.18+), or {@code null} when not
 *     archived
 * @param maxActiveMs optional active-time limit in milliseconds, or {@code null} for no limit
 * @param maxReleases optional release limit, or {@code null} when absent
 * @param raw all fields returned by the server
 */
public record FlowPolicy(
        String type,
        String state,
        long generation,
        String archive,
        Long maxActiveMs,
        Long maxReleases,
        Map<String, Object> raw) {
    /** Defensively copies {@code raw}. */
    public FlowPolicy {
        raw = ImmutableCopies.map(raw);
    }

    /**
     * Decodes a server policy reply from {@link FerricStoreClient#policyGet(String, String)} or
     * {@link FerricStoreClient#installPolicy(String, FlowPolicyOptions)}.
     *
     * <pre>{@code
     * FlowPolicy policy = FlowPolicy.from(client.policyGet("invoice", null));
     * System.out.println(policy.generation() + ": " + policy.archive());
     * }</pre>
     *
     * @param response the raw map returned by the server
     * @return decoded policy
     * @throws FerricStoreException if {@code response} is not a valid policy map
     */
    public static FlowPolicy from(Object response) {
        return FlowArchives.parsePolicy(response);
    }
}
