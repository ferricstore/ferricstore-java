package com.ferricstore;

import java.util.ArrayList;
import java.util.List;

public record ClaimDueOptions(
        String type,
        String state,
        List<String> states,
        String worker,
        String partitionKey,
        List<String> partitionKeys,
        long leaseMs,
        int limit,
        long nowMs,
        Long blockMs,
        Long priority,
        Boolean reclaimExpired,
        Long reclaimRatio,
        Boolean payload,
        Long payloadMaxBytes,
        List<String> values,
        /**
         * Claim/reclaim helpers reject this option before sending because the Java helper has no
         * typed-map encoding for it.
         */
        Long valueMaxBytes,
        boolean jobOnly,
        boolean includeState,
        boolean includeAttributes,
        /** Fork group of the arm to claim (FerricStore 0.12.25+); set with forkArm. */
        String forkGroup,
        /** Fork arm to claim; set with forkGroup. */
        String forkArm,
        /** Partitions to take Flows from first, best first ({@code ferricstore2} 0.2.12+). */
        List<String> preferPartitions,
        /** Bounds the preference; null means the server's default of 60,000. */
        Long preferWindowMs) {
    public ClaimDueOptions {
        preferPartitions = ClaimPreference.requirePartitions(preferPartitions);
        FlowValidation.requireOptionalPositive(preferWindowMs, "preferWindowMs");
        states = ImmutableCopies.list(states);
        partitionKeys = ImmutableCopies.list(partitionKeys);
        values = ImmutableCopies.list(values);
    }

    /** Options without a fork arm, as before fork claims existed. */
    public ClaimDueOptions(
            String type,
            String state,
            List<String> states,
            String worker,
            String partitionKey,
            List<String> partitionKeys,
            long leaseMs,
            int limit,
            long nowMs,
            Long blockMs,
            Long priority,
            Boolean reclaimExpired,
            Long reclaimRatio,
            Boolean payload,
            Long payloadMaxBytes,
            List<String> values,
            Long valueMaxBytes,
            boolean jobOnly,
            boolean includeState,
            boolean includeAttributes) {
        this(
                type,
                state,
                states,
                worker,
                partitionKey,
                partitionKeys,
                leaseMs,
                limit,
                nowMs,
                blockMs,
                priority,
                reclaimExpired,
                reclaimRatio,
                payload,
                payloadMaxBytes,
                values,
                valueMaxBytes,
                jobOnly,
                includeState,
                includeAttributes,
                null,
                null);
    }

    /** Options without a preference, as before claims could prefer partitions. */
    public ClaimDueOptions(
            String type,
            String state,
            List<String> states,
            String worker,
            String partitionKey,
            List<String> partitionKeys,
            long leaseMs,
            int limit,
            long nowMs,
            Long blockMs,
            Long priority,
            Boolean reclaimExpired,
            Long reclaimRatio,
            Boolean payload,
            Long payloadMaxBytes,
            List<String> values,
            Long valueMaxBytes,
            boolean jobOnly,
            boolean includeState,
            boolean includeAttributes,
            String forkGroup,
            String forkArm) {
        this(
                type,
                state,
                states,
                worker,
                partitionKey,
                partitionKeys,
                leaseMs,
                limit,
                nowMs,
                blockMs,
                priority,
                reclaimExpired,
                reclaimRatio,
                payload,
                payloadMaxBytes,
                values,
                valueMaxBytes,
                jobOnly,
                includeState,
                includeAttributes,
                forkGroup,
                forkArm,
                null,
                null);
    }

    public static Builder builder(String type, String worker) {
        return new Builder(type, worker);
    }

    public static final class Builder {
        private final String type;
        private final String worker;
        private String state = "queued";
        private final List<String> states = new ArrayList<>();
        private String partitionKey;
        private final List<String> partitionKeys = new ArrayList<>();
        private long leaseMs = 30_000;
        private int limit = 1;
        private long nowMs;
        private Long blockMs;
        private Long priority;
        private Boolean reclaimExpired;
        private Long reclaimRatio;
        private Boolean payload;
        private Long payloadMaxBytes;
        private final List<String> values = new ArrayList<>();
        private Long valueMaxBytes;
        private boolean jobOnly;
        private boolean includeState;
        private boolean includeAttributes;
        private String forkGroup;
        private String forkArm;
        private List<String> preferPartitions = List.of();
        private Long preferWindowMs;

        private Builder(String type, String worker) {
            this.type = type;
            this.worker = worker;
        }

        public Builder state(String value) {
            this.state = value;
            this.states.clear();
            return this;
        }

        public Builder states(List<String> values) {
            this.state = null;
            this.states.clear();
            this.states.addAll(values);
            return this;
        }

        public Builder partitionKey(String value) {
            this.partitionKey = value;
            this.partitionKeys.clear();
            return this;
        }

        public Builder partitionKeys(List<String> values) {
            this.partitionKey = null;
            this.partitionKeys.clear();
            this.partitionKeys.addAll(values);
            return this;
        }

        public Builder leaseMs(long value) {
            this.leaseMs = value;
            return this;
        }

        public Builder limit(int value) {
            this.limit = value;
            return this;
        }

        public Builder nowMs(long value) {
            this.nowMs = value;
            return this;
        }

        public Builder blockMs(long value) {
            this.blockMs = value;
            return this;
        }

        public Builder priority(long value) {
            this.priority = value;
            return this;
        }

        public Builder reclaimExpired(boolean value) {
            this.reclaimExpired = value;
            return this;
        }

        public Builder reclaimRatio(long value) {
            this.reclaimRatio = value;
            return this;
        }

        public Builder payload(boolean value) {
            this.payload = value;
            return this;
        }

        public Builder payloadMaxBytes(long value) {
            this.payloadMaxBytes = value;
            return this;
        }

        public Builder value(String name) {
            this.values.add(name);
            return this;
        }

        public Builder values(List<String> names) {
            this.values.clear();
            this.values.addAll(names);
            return this;
        }

        /**
         * Sets a named-value response cap. Claim/reclaim currently reject this option instead of
         * silently dropping it because their Java command helper has no typed-map encoding for it.
         */
        public Builder valueMaxBytes(long value) {
            this.valueMaxBytes = value;
            return this;
        }

        public Builder jobOnly(boolean value) {
            this.jobOnly = value;
            return this;
        }

        public Builder includeState(boolean value) {
            this.includeState = value;
            return this;
        }

        public Builder includeAttributes(boolean value) {
            this.includeAttributes = value;
            return this;
        }

        /**
         * Claims one arm of a fork group (FerricStore 0.12.25+). Fork claims take the group's
         * partition, so they cannot set a partition key.
         */
        public Builder fork(String group, String arm) {
            this.forkGroup = group;
            this.forkArm = arm;
            return this;
        }

        /**
         * Takes Flows from these partitions first, best first; the others follow once those have
         * none due ({@code ferricstore2} 0.2.12+). At most 16, each one the claim takes from: claim
         * partition key {@code ANY} or list them in {@link #partitionKeys(List)}. Null or empty
         * prefers nothing.
         */
        public Builder preferPartitions(List<String> values) {
            this.preferPartitions = ClaimPreference.requirePartitions(values);
            return this;
        }

        /**
         * Bounds the preference: no Flow is passed over for a preferred one that fell due this many
         * milliseconds or more after it. The server's default is 60,000.
         */
        public Builder preferWindowMs(long value) {
            FlowValidation.requirePositive(value, "preferWindowMs");
            this.preferWindowMs = value;
            return this;
        }

        public ClaimDueOptions build() {
            return new ClaimDueOptions(
                    type,
                    state,
                    List.copyOf(states),
                    worker,
                    partitionKey,
                    List.copyOf(partitionKeys),
                    leaseMs,
                    limit,
                    nowMs,
                    blockMs,
                    priority,
                    reclaimExpired,
                    reclaimRatio,
                    payload,
                    payloadMaxBytes,
                    List.copyOf(values),
                    valueMaxBytes,
                    jobOnly,
                    includeState,
                    includeAttributes,
                    forkGroup,
                    forkArm,
                    preferPartitions,
                    preferWindowMs);
        }
    }
}
