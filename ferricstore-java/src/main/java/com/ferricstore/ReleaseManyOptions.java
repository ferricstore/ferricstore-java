package com.ferricstore;

import java.util.List;

/**
 * Hands many claimed Flows back without counting a failed try. See {@link
 * FerricStoreClient#releaseMany(ReleaseManyOptions)}.
 *
 * <p>A worker that has to stop gives back what it has not started:
 *
 * <pre>{@code
 * List<ClaimedItem> notStarted = client.claimJobs(
 *         ClaimDueOptions.builder("encode-video", "gpu-1").limit(5).build());
 * client.releaseMany(ReleaseManyOptions.builder(notStarted)
 *         .reason("shutting down")
 *         .independent(true)
 *         .build());
 * }</pre>
 *
 * @param partitionKey the partition of all Flows; {@code null} takes the partition of each item
 * @param items the claimed Flows
 * @param runAtMs not to be claimed before this time, in milliseconds since 1970; 0 means now
 * @param reason why, 1 to 64 bytes, kept in the history; {@code null} for none
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param independent {@code true} decides each Flow on its own; otherwise one refused Flow refuses
 *     all of its partition
 */
public record ReleaseManyOptions(
        String partitionKey,
        List<ClaimedItem> items,
        long runAtMs,
        String reason,
        long nowMs,
        Boolean independent) {
    /**
     * Checks the values and copies the list.
     *
     * @throws IllegalArgumentException if a number is negative or the reason is not 1 to 64 bytes
     *     long
     */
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

    /**
     * Starts the description of a hand-back of many Flows.
     *
     * <pre>{@code
     * ReleaseManyOptions.builder(List.of(
     *         new ClaimedItem("video-1", "gpu-1:1700000000000:1", 1, "videos"))).build();
     * }</pre>
     *
     * @param items the claimed Flows, with their tokens. With an empty list nothing is sent
     * @return a new builder
     */
    public static Builder builder(List<ClaimedItem> items) {
        return new Builder(items);
    }

    /**
     * Collects the settings for {@link ReleaseManyOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * ReleaseManyOptions.builder(List.of(
     *                 new ClaimedItem("video-1", "gpu-1:1700000000000:1", 1, "videos")))
     *         .reason("shutting down")
     *         .independent(true)
     *         .build();
     * }</pre>
     */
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

        /**
         * The partition all these Flows are in. Leave it out when they are in different ones: each
         * item then brings its own.
         *
         * @param value the partition key; {@code null} takes the partition of each item
         * @return this builder
         */
        public Builder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * Holds the Flows back until a time.
         *
         * @param value milliseconds since 1970; 0 means that they can be claimed at once
         * @return this builder
         */
        public Builder runAtMs(long value) {
            runAtMs = value;
            return this;
        }

        /**
         * Why the Flows are handed back. It shows in the history of each.
         *
         * @param value 1 to 64 bytes
         * @return this builder
         */
        public Builder reason(String value) {
            reason = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970; 0 means the clock of this machine
         * @return this builder
         */
        public Builder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Decides each Flow on its own, so one lost claim does not keep the others from being
         * handed back. {@link ReleaseManyResult#failures()} then names the refused ones.
         *
         * @param value {@code true} to decide one by one; the default is {@code false}
         * @return this builder
         */
        public Builder independent(boolean value) {
            independent = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#releaseMany(ReleaseManyOptions)}
         * @throws IllegalArgumentException if a number is negative or the reason is not 1 to 64
         *     bytes long
         */
        public ReleaseManyOptions build() {
            return new ReleaseManyOptions(partitionKey, items, runAtMs, reason, nowMs, independent);
        }
    }
}
