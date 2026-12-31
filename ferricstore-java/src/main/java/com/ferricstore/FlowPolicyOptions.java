package com.ferricstore;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The rules for all Flows of a type: how to try again, how long to keep them, in which order they
 * run, and what can be counted.
 *
 * <p>Set them once when you deploy, with {@link FerricStoreClient#installPolicy(String,
 * FlowPolicyOptions)}, and leave these settings out of everything else. What you do not name stays
 * as it is.
 *
 * <pre>{@code
 * client.installPolicy("charge-card", FlowPolicyOptions.builder()
 *         .retry(new RetryPolicy(5, "exponential", 2_000L, 60_000L, 20, "needs-help"))
 *         .retentionTtlMs(Duration.ofDays(1).toMillis())
 *         .indexedAttribute("region")
 *         .build());
 * }</pre>
 *
 * @param state the state that {@code mode} and {@code retry} hold for; {@code null} means the whole
 *     type
 * @param retry how to try again; {@code null} leaves it as it is
 * @param retentionTtlMs how long Flows can be read after they have ended, in milliseconds
 * @param maxActiveMs give up on a Flow this long after it was created
 * @param replace {@code true} puts everything you do not name back to its default
 * @param expectedGeneration change the rules only if they still have this generation
 * @param indexedAttributes up to 3 attributes that can be counted and filtered by
 * @param indexedAttributesPresent whether {@code indexedAttributes} was set, also to an empty list
 * @param indexedStateMeta the one state fact that can be counted and filtered by
 * @param mode the order in {@code state}
 * @param states rules for single states, by name
 * @param maxReleases how often a Flow may be handed back before that counts as a failed try
 * @param archive S3 archive class name for finished Flows ({@code ferricstore2} 0.2.18+); {@code
 *     null} when omitted or cleared via {@link Builder#clearArchive()}
 * @param archivePresent whether {@code archive} was explicitly set or cleared; when {@code false}
 *     the server keeps any existing archive class unchanged
 */
public record FlowPolicyOptions(
        String state,
        RetryPolicy retry,
        Long retentionTtlMs,
        MaxActiveMs maxActiveMs,
        Boolean replace,
        Long expectedGeneration,
        List<String> indexedAttributes,
        boolean indexedAttributesPresent,
        String indexedStateMeta,
        FlowStateMode mode,
        Map<String, FlowStatePolicy> states,
        Long maxReleases,
        String archive,
        boolean archivePresent) {
    private static final long MAX_RELEASES = 1_000_000;

    /**
     * Checks the limits and copies the collections.
     *
     * @throws IllegalArgumentException if {@code maxReleases} is out of range, {@code archive} is
     *     invalid, or {@code archive} is combined with a state-scoped policy
     */
    public FlowPolicyOptions {
        indexedAttributes = ImmutableCopies.list(indexedAttributes);
        states = ImmutableCopies.map(states);
        requireMaxReleases(maxReleases);
        if (archivePresent) {
            if (state != null) {
                throw new IllegalArgumentException(
                        "archive is a type-level policy option and cannot be set on a state");
            }
            if (archive != null) {
                FlowArchives.requireArchiveClass(archive);
            }
        } else if (archive != null) {
            throw new IllegalArgumentException("archive must be null when archivePresent is false");
        }
    }

    /**
     * Makes the rules without a limit for releases. The {@link #builder()} is easier to read.
     *
     * <pre>{@code
     * new FlowPolicyOptions(null, new RetryPolicy(5, null, null, null, null, null),
     *         null, null, null, null, List.of(), false, null, null, Map.of());
     * }</pre>
     *
     * @param state the state that {@code mode} and {@code retry} hold for; {@code null} means the
     *     whole type
     * @param retry how to try again
     * @param retentionTtlMs how long Flows can be read after they have ended, in milliseconds
     * @param maxActiveMs give up on a Flow this long after it was created
     * @param replace {@code true} puts everything you do not name back to its default
     * @param expectedGeneration change the rules only if they still have this generation
     * @param indexedAttributes up to 3 attributes that can be counted and filtered by
     * @param indexedAttributesPresent whether {@code indexedAttributes} was set, also to an empty
     *     list
     * @param indexedStateMeta the one state fact that can be counted and filtered by
     * @param mode the order in {@code state}
     * @param states rules for single states, by name
     */
    public FlowPolicyOptions(
            String state,
            RetryPolicy retry,
            Long retentionTtlMs,
            MaxActiveMs maxActiveMs,
            Boolean replace,
            Long expectedGeneration,
            List<String> indexedAttributes,
            boolean indexedAttributesPresent,
            String indexedStateMeta,
            FlowStateMode mode,
            Map<String, FlowStatePolicy> states) {
        this(
                state,
                retry,
                retentionTtlMs,
                maxActiveMs,
                replace,
                expectedGeneration,
                indexedAttributes,
                indexedAttributesPresent,
                indexedStateMeta,
                mode,
                states,
                null,
                null,
                false);
    }

    /**
     * Makes the rules without an archive class change. The {@link #builder()} is easier to read.
     *
     * <pre>{@code
     * new FlowPolicyOptions(null, null, null, null, null, null, List.of(), false, null, null,
     *         Map.of(), 50L);
     * }</pre>
     *
     * @param state the state that {@code mode} and {@code retry} hold for; {@code null} means the
     *     whole type
     * @param retry how to try again
     * @param retentionTtlMs how long Flows can be read after they have ended, in milliseconds
     * @param maxActiveMs give up on a Flow this long after it was created
     * @param replace {@code true} puts everything you do not name back to its default
     * @param expectedGeneration change the rules only if they still have this generation
     * @param indexedAttributes up to 3 attributes that can be counted and filtered by
     * @param indexedAttributesPresent whether {@code indexedAttributes} was set, also to an empty
     *     list
     * @param indexedStateMeta the one state fact that can be counted and filtered by
     * @param mode the order in {@code state}
     * @param states rules for single states, by name
     * @param maxReleases how often a Flow may be handed back before that counts as a failed try
     */
    public FlowPolicyOptions(
            String state,
            RetryPolicy retry,
            Long retentionTtlMs,
            MaxActiveMs maxActiveMs,
            Boolean replace,
            Long expectedGeneration,
            List<String> indexedAttributes,
            boolean indexedAttributesPresent,
            String indexedStateMeta,
            FlowStateMode mode,
            Map<String, FlowStatePolicy> states,
            Long maxReleases) {
        this(
                state,
                retry,
                retentionTtlMs,
                maxActiveMs,
                replace,
                expectedGeneration,
                indexedAttributes,
                indexedAttributesPresent,
                indexedStateMeta,
                mode,
                states,
                maxReleases,
                null,
                false);
    }

    private static void requireMaxReleases(Long value) {
        if (value != null && (value < 0 || value > MAX_RELEASES)) {
            throw new IllegalArgumentException("maxReleases must be between 0 and " + MAX_RELEASES);
        }
    }

    /**
     * Starts a set of rules.
     *
     * <pre>{@code
     * client.installPolicy("send-email", FlowPolicyOptions.builder().maxReleases(20).build());
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects the rules for {@link FlowPolicyOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <p>Two states with different rules:
     *
     * <pre>{@code
     * FlowPolicyOptions.builder()
     *         .statePolicy("packing", FlowStatePolicy.fifo())
     *         .statePolicy("ask-partner", FlowStatePolicy.parallel(
     *                 new RetryPolicy(10, "exponential", 5_000L, 600_000L, 20, "failed")))
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private String state;
        private RetryPolicy retry;
        private Long retentionTtlMs;
        private MaxActiveMs maxActiveMs;
        private Boolean replace;
        private Long expectedGeneration;
        private final List<String> indexedAttributes = new ArrayList<>();
        private boolean indexedAttributesPresent;
        private String indexedStateMeta;
        private FlowStateMode mode;
        private final Map<String, FlowStatePolicy> states = new LinkedHashMap<>();
        private Long maxReleases;
        private String archive;
        private boolean archivePresent;

        /** Starts with nothing set; {@link FlowPolicyOptions#builder()} does the same. */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Builder() {}

        /**
         * Limits {@link #mode(FlowStateMode)} and {@link #retry(RetryPolicy)} to one state. For
         * several states use {@link #statePolicy(String, FlowStatePolicy)}.
         *
         * @param value the state; without it {@code retry} holds for the whole type
         * @return this builder
         */
        public Builder state(String value) {
            state = value;
            return this;
        }

        /**
         * How a failed Flow is tried again. Without rules of your own the server tries 3 times,
         * after about 1, 2 and 4 seconds.
         *
         * @param value the rules
         * @return this builder
         */
        public Builder retry(RetryPolicy value) {
            retry = value;
            return this;
        }

        /**
         * How long Flows of this type can be read after they have ended. The server's default is 7
         * days.
         *
         * @param value milliseconds, up to a year
         * @return this builder
         */
        public Builder retentionTtlMs(long value) {
            retentionTtlMs = value;
            return this;
        }

        /**
         * Gives up on every Flow of this type that has not ended this long after it was created.
         *
         * @param value 1 to 31,536,000,000 milliseconds (one year)
         * @return this builder
         * @throws IllegalArgumentException if the number is out of range
         */
        public Builder maxActiveMs(long value) {
            maxActiveMs = MaxActiveMs.of(value);
            return this;
        }

        /**
         * Gives up on Flows of this type after a time; {@link MaxActiveMs#infinity()} removes such
         * a limit.
         *
         * @param value the limit
         * @return this builder
         */
        public Builder maxActiveMs(MaxActiveMs value) {
            maxActiveMs = value;
            return this;
        }

        /**
         * How often a Flow may be handed back with {@link
         * FerricStoreClient#release(ReleaseOptions)} before a further release counts as a failed
         * try. It keeps a Flow that no worker can do from going round for ever. Needs ferricstore2
         * 0.2.11 or newer; FerricStore 0.12 refuses it with a syntax error.
         *
         * @param value 0 to 1,000,000; the server's default is 100
         * @return this builder
         * @throws IllegalArgumentException if the number is out of range
         */
        public Builder maxReleases(long value) {
            requireMaxReleases(value);
            maxReleases = value;
            return this;
        }

        /**
         * Puts everything you do not name back to its default, so the rules are exactly what your
         * code says.
         *
         * @param value {@code true} to start from the defaults; the default {@code false} changes
         *     only what you name
         * @return this builder
         */
        public Builder replace(boolean value) {
            replace = value;
            return this;
        }

        /**
         * Changes the rules only if nobody else has changed them since you read them, so two
         * deploys cannot overwrite each other.
         *
         * @param value the {@code generation} from {@link FerricStoreClient#policyGet(String,
         *     String)}; 0 means only if there are no rules yet
         * @return this builder
         * @throws IllegalArgumentException if the number is negative
         */
        public Builder expectedGeneration(long value) {
            if (value < 0) {
                throw new IllegalArgumentException("expectedGeneration must be non-negative");
            }
            expectedGeneration = value;
            return this;
        }

        /**
         * Makes one attribute searchable: {@link FlowInsights} can then count by it, and queries
         * can filter by it.
         *
         * @param value the name of the attribute; up to 3 for each type
         * @return this builder
         */
        public Builder indexedAttribute(String value) {
            indexedAttributesPresent = true;
            indexedAttributes.add(value);
            return this;
        }

        /**
         * Makes several attributes searchable. An empty list turns that off for all.
         *
         * @param values up to 3 names
         * @return this builder
         */
        public Builder indexedAttributes(List<String> values) {
            indexedAttributesPresent = true;
            indexedAttributes.clear();
            indexedAttributes.addAll(values);
            return this;
        }

        /**
         * Makes one fact about the states searchable, such as {@code reviewer}.
         *
         * @param value the name of the fact
         * @return this builder
         */
        public Builder indexedStateMeta(String value) {
            indexedStateMeta = value;
            return this;
        }

        /**
         * Whether the Flows of a state run side by side or one after the other. It needs {@link
         * #state(String)}.
         *
         * @param value the order
         * @return this builder
         */
        public Builder mode(FlowStateMode value) {
            mode = value;
            return this;
        }

        /**
         * Sets the rules for one state. Call it once for each state that needs rules of its own.
         *
         * @param state the state
         * @param policy its rules
         * @return this builder
         * @throws IllegalArgumentException if the state is blank
         */
        public Builder statePolicy(String state, FlowStatePolicy policy) {
            FlowValidation.requireText(state, "policy state");
            states.put(state, Objects.requireNonNull(policy, "policy"));
            return this;
        }

        /**
         * Sets the rules for several states.
         *
         * @param values the rules by state
         * @return this builder
         * @throws IllegalArgumentException if a state is blank
         */
        public Builder statePolicies(Map<String, FlowStatePolicy> values) {
            states.clear();
            values.forEach(this::statePolicy);
            return this;
        }

        /**
         * Keeps finished Flows of this type in S3 when their retention ends, under the named
         * archive class. Type-level only; cannot be combined with {@link #state(String)}.
         *
         * <p>Requires {@code ferricstore2} 0.2.18 or newer. Leaving {@code archive} unset on a
         * later {@code installPolicy} call preserves the existing archive class.
         *
         * @param className archive class name: 1 to 32 characters matching {@code [a-z0-9-]}, and
         *     not {@code "none"}
         * @return this builder
         * @throws IllegalArgumentException if {@code className} does not match {@code [a-z0-9-]} of
         *     length 1..32 or equals {@code "none"}
         */
        public Builder archive(String className) {
            FlowArchives.requireArchiveClass(className);
            this.archive = className;
            this.archivePresent = true;
            return this;
        }

        /**
         * Removes the archive class from this type's policy ({@code ARCHIVE NONE}), so finished
         * Flows are no longer kept in S3 when their retention ends. Type-level only.
         *
         * <p>Requires {@code ferricstore2} 0.2.18 or newer.
         *
         * @return this builder
         */
        public Builder clearArchive() {
            this.archive = null;
            this.archivePresent = true;
            return this;
        }

        /**
         * Makes the rules.
         *
         * @return the rules, ready for {@link FerricStoreClient#installPolicy(String,
         *     FlowPolicyOptions)}
         */
        public FlowPolicyOptions build() {
            return new FlowPolicyOptions(
                    state,
                    retry,
                    retentionTtlMs,
                    maxActiveMs,
                    replace,
                    expectedGeneration,
                    indexedAttributes,
                    indexedAttributesPresent,
                    indexedStateMeta,
                    mode,
                    states,
                    maxReleases,
                    archive,
                    archivePresent);
        }
    }
}
