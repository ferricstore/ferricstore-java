package com.ferricstore;

/**
 * Hands one claimed Flow back with no attempt spent. Needs {@code ferricstore2} 0.2.11 or newer.
 *
 * @param runAtMs when the Flow is due again; zero means now
 * @param reason kept in the Flow's history, 1 to 64 bytes; {@code null} for none
 */
public record ReleaseOptions(
        String id,
        String leaseToken,
        long fencingToken,
        String partitionKey,
        long runAtMs,
        String reason,
        long nowMs) {
    public ReleaseOptions {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireText(leaseToken, "flow lease token");
        FlowValidation.requireFencingToken(fencingToken);
        FlowValidation.requireNonNegative(runAtMs, "runAtMs");
        FlowValidation.requireNonNegative(nowMs, "nowMs");
        FlowReleases.requireReason(reason);
    }

    public static Builder builder(String id, String leaseToken, long fencingToken) {
        return new Builder(id, leaseToken, fencingToken);
    }

    public static final class Builder {
        private final String id;
        private final String leaseToken;
        private final long fencingToken;
        private String partitionKey;
        private long runAtMs;
        private String reason;
        private long nowMs;

        private Builder(String id, String leaseToken, long fencingToken) {
            this.id = id;
            this.leaseToken = leaseToken;
            this.fencingToken = fencingToken;
        }

        public Builder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /** Delays the next claim until this time. */
        public Builder runAtMs(long value) {
            runAtMs = value;
            return this;
        }

        /** Kept in the Flow's history, 1 to 64 bytes. */
        public Builder reason(String value) {
            reason = value;
            return this;
        }

        public Builder nowMs(long value) {
            nowMs = value;
            return this;
        }

        public ReleaseOptions build() {
            return new ReleaseOptions(
                    id, leaseToken, fencingToken, partitionKey, runAtMs, reason, nowMs);
        }
    }
}
