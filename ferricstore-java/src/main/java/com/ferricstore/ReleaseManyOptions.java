package com.ferricstore;

import java.util.List;

/**
 * Hands claimed Flows back with no attempt spent. Needs {@code ferricstore2} 0.2.11 or newer.
 *
 * @param partitionKey the partition of every item; {@code null} when each item names its own
 * @param runAtMs when the Flows are due again; zero means now
 * @param reason kept in each Flow's history, 1 to 64 bytes; {@code null} for none
 * @param independent whether an item the server rejects leaves the others released
 */
public record ReleaseManyOptions(
        String partitionKey,
        List<ClaimedItem> items,
        long runAtMs,
        String reason,
        long nowMs,
        Boolean independent) {
    public ReleaseManyOptions {
        items = ImmutableCopies.list(items);
        FlowValidation.requireNonNegative(runAtMs, "runAtMs");
        FlowValidation.requireNonNegative(nowMs, "nowMs");
        FlowReleases.requireReason(reason);
        if (partitionKey == null) {
            for (ClaimedItem item : items) {
                FlowValidation.requireText(item.partitionKey(), "mixed item partition key");
            }
        }
    }

    public static Builder builder(List<ClaimedItem> items) {
        return new Builder(items);
    }

    public static final class Builder {
        private final List<ClaimedItem> items;
        private String partitionKey;
        private long runAtMs;
        private String reason;
        private long nowMs;
        private Boolean independent;

        private Builder(List<ClaimedItem> items) {
            this.items = List.copyOf(items);
        }

        public Builder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /** Delays the next claims until this time. */
        public Builder runAtMs(long value) {
            runAtMs = value;
            return this;
        }

        /** Kept in each Flow's history, 1 to 64 bytes. */
        public Builder reason(String value) {
            reason = value;
            return this;
        }

        public Builder nowMs(long value) {
            nowMs = value;
            return this;
        }

        public Builder independent(boolean value) {
            independent = value;
            return this;
        }

        public ReleaseManyOptions build() {
            return new ReleaseManyOptions(partitionKey, items, runAtMs, reason, nowMs, independent);
        }
    }
}
