package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Which children a Flow starts, and what the Flow does when they have ended. See {@link
 * FerricStoreClient#spawnChildren(SpawnChildrenOptions)}.
 *
 * <p>Name the parent's partition, its fencing token and its next state {@link
 * Builder#success(String)}. {@link Builder#failure(String)} and {@link Builder#waitState(String)}
 * are needed too, unless the parent does not wait.
 *
 * <p>An order waits in {@code packing} and goes to {@code packed} once every parcel is ready:
 *
 * <pre>{@code
 * ClaimDueOptions paid = ClaimDueOptions.builder("ship-order", "splitter-1")
 *         .state("paid")
 *         .partitionKey("ANY")
 *         .build();
 * for (FlowRecord order : client.claimDue(paid)) {
 *     client.spawnChildren(SpawnChildrenOptions.builder(order.id(), List.of(
 *                     new ChildSpec(order.id() + "-rome", "pack-parcel", "lamp"),
 *                     new ChildSpec(order.id() + "-oslo", "pack-parcel", "chair")))
 *             .groupId("parcels")
 *             .partitionKey(order.partitionKey())
 *             .leaseToken(order.leaseToken())
 *             .fencingToken(order.fencingToken())
 *             .fromState("running")
 *             .waitState("packing")
 *             .success("packed")
 *             .failure("needs-help")
 *             .build());
 * }
 * }</pre>
 *
 * @param parentFlowId the Flow that starts the children
 * @param children the children
 * @param partitionKey the parent's partition, from {@link ClaimedFlow#partitionKey()}
 * @param leaseToken the token of your claim of the parent; {@code null} when nobody holds it
 * @param fencingToken the parent's fencing token; 0 when it was never claimed
 * @param groupId the name of this group of children
 * @param waitMode what the parent waits for: {@code all}, {@code any} or {@code none}
 * @param waitState the state the parent waits in
 * @param success the state it goes to when the wait is over
 * @param failure the state it goes to when a child failed and that counts
 * @param fromState the state the parent must be in now; {@code null} for any
 * @param onChildFailed {@code fail_parent} or {@code ignore}; {@code null} means {@code
 *     fail_parent}
 * @param onParentClosed {@code cancel_children} or {@code abandon_children}; {@code null} means
 *     {@code cancel_children}
 * @param maxActiveMs how long each child may take in all; {@code null} for what the type says
 * @param values named values for every child
 * @param valueRefs named values for every child that are stored already
 * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it was
 *     started with {@code --client-clock true}); 0 means the clock of the server
 */
public record SpawnChildrenOptions(
        String parentFlowId,
        List<ChildSpec> children,
        String partitionKey,
        String leaseToken,
        Long fencingToken,
        String groupId,
        String waitMode,
        String waitState,
        String success,
        String failure,
        String fromState,
        String onChildFailed,
        String onParentClosed,
        MaxActiveMs maxActiveMs,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        long nowMs) {
    /** Copies the list and the maps, so a later change to yours has no effect. */
    public SpawnChildrenOptions {
        children = ImmutableCopies.list(children);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
    }

    /**
     * Starts the description of a group of children.
     *
     * <p>A report starts a mail and does not wait for it:
     *
     * <pre>{@code
     * SpawnChildrenOptions.builder("report-3", List.of(
     *                 new ChildSpec("report-3-mail", "send-email", "ann@example.com")))
     *         .partitionKey("reports")
     *         .fencingToken(0)
     *         .waitMode("none")
     *         .success("done")
     *         .failure("done")
     *         .build();
     * }</pre>
     *
     * @param parentFlowId the Flow that starts the children
     * @param children at least one child, up to 100,000
     * @return a new builder that waits for all children of the group {@code default}
     */
    public static Builder builder(String parentFlowId, List<ChildSpec> children) {
        return new Builder(parentFlowId, children);
    }

    /**
     * Collects the settings for {@link SpawnChildrenOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <p>Ask three translators and go on with the first answer:
     *
     * <pre>{@code
     * SpawnChildrenOptions.builder("page-7", List.of(
     *                 new ChildSpec("page-7-a", "translate", "Good night"),
     *                 new ChildSpec("page-7-b", "translate", "Good night"),
     *                 new ChildSpec("page-7-c", "translate", "Good night")))
     *         .partitionKey("book-1")
     *         .fencingToken(0)
     *         .waitMode("any")
     *         .waitState("translating")
     *         .onChildFailed("ignore")
     *         .success("translated")
     *         .failure("untranslated")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String parentFlowId;
        private final List<ChildSpec> children;
        private String partitionKey;
        private String leaseToken;
        private Long fencingToken;
        private String groupId = "default";
        private String waitMode = "all";
        private String waitState;
        private String success;
        private String failure;
        private String fromState;
        private String onChildFailed;
        private String onParentClosed;
        private MaxActiveMs maxActiveMs;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private long nowMs;

        private Builder(String parentFlowId, List<ChildSpec> children) {
            this.parentFlowId = parentFlowId;
            this.children = List.copyOf(children);
        }

        /**
         * The parent's partition. The server asks for it, also when you created the parent without
         * one: take it from the claim or from {@link FerricStoreClient#get(String, String)} then.
         *
         * @param value the partition key
         * @return this builder
         */
        public Builder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        /**
         * Proves that you hold the parent.
         *
         * @param value the token of your claim; leave it out for a parent that nobody holds
         * @return this builder
         */
        public Builder leaseToken(String value) {
            this.leaseToken = value;
            return this;
        }

        /**
         * The parent's present fencing token. The server asks for it always.
         *
         * @param value the number from your claim; 0 for a parent that was never claimed
         * @return this builder
         */
        public Builder fencingToken(long value) {
            this.fencingToken = value;
            return this;
        }

        /**
         * Names the group, so a Flow can have several, one after another. The default is {@code
         * default}.
         *
         * <p>A group is made once. Spawning the same children again answers {@code OK} on
         * ferricstore2; FerricStore (Elixir) refuses it with "child group idempotency conflict", as
         * both do for other children.
         *
         * @param value up to 128 bytes
         * @return this builder
         */
        public Builder groupId(String value) {
            this.groupId = value;
            return this;
        }

        /**
         * What the parent waits for.
         *
         * @param value {@code all} (the default): until every child has ended; {@code any}: until
         *     one has completed; {@code none}: the parent goes to its {@link #success(String)}
         *     state at once
         * @return this builder
         */
        public Builder waitMode(String value) {
            this.waitMode = value;
            return this;
        }

        /**
         * The state the parent waits in. Choose one that no worker claims.
         *
         * @param value the state; needed unless {@link #waitMode(String)} is {@code none}
         * @return this builder
         */
        public Builder waitState(String value) {
            this.waitState = value;
            return this;
        }

        /**
         * The state the parent goes to when the wait is over. A worker claims it there and reads
         * the results with {@link FerricStoreClient#childResults(String, String, String)}.
         *
         * @param value the state; always needed
         * @return this builder
         */
        public Builder success(String value) {
            this.success = value;
            return this;
        }

        /**
         * The state the parent goes to when a child fails, unless {@link #onChildFailed(String)} is
         * {@code ignore}.
         *
         * @param value the state; needed unless {@link #waitMode(String)} is {@code none}
         * @return this builder
         */
        public Builder failure(String value) {
            this.failure = value;
            return this;
        }

        /**
         * Spawns only if the parent is in this state now.
         *
         * @param value {@code running} for a parent you hold, otherwise its own state
         * @return this builder
         */
        public Builder fromState(String value) {
            this.fromState = value;
            return this;
        }

        /**
         * What one failed child means for the parent.
         *
         * @param value {@code fail_parent} (the default): the parent goes to {@link
         *     #failure(String)} at once; {@code ignore}: a failed child counts as one that has
         *     ended
         * @return this builder
         */
        public Builder onChildFailed(String value) {
            this.onChildFailed = value;
            return this;
        }

        /**
         * What happens to the children when the parent ends before them.
         *
         * @param value {@code cancel_children} (the default), or {@code abandon_children} to let
         *     them go on
         * @return this builder
         */
        public Builder onParentClosed(String value) {
            this.onParentClosed = value;
            return this;
        }

        /**
         * Limits how long each child may take from its creation to its end, waiting included. A
         * child that is late fails.
         *
         * @param value milliseconds
         * @return this builder
         */
        public Builder maxActiveMs(long value) {
            this.maxActiveMs = MaxActiveMs.of(value);
            return this;
        }

        /**
         * Limits how long each child may take, or lifts the limit of the type with {@link
         * MaxActiveMs#infinity()}.
         *
         * @param value the limit; {@code null} takes what the type says
         * @return this builder
         */
        public Builder maxActiveMs(MaxActiveMs value) {
            this.maxActiveMs = value;
            return this;
        }

        /**
         * Gives every child the same named value.
         *
         * @param name up to 256 bytes
         * @param value any object your codec can encode
         * @return this builder
         */
        public Builder value(String name, Object value) {
            this.values.put(name, value);
            return this;
        }

        /**
         * Gives every child the same named values.
         *
         * @param values the values by name
         * @return this builder
         */
        public Builder values(Map<String, ?> values) {
            this.values.putAll(values);
            return this;
        }

        /**
         * Gives every child a named value that is stored already, so a large text is stored once
         * for all. The value must be in the partition of the children.
         *
         * @param name the name in each child
         * @param ref the reference, from {@link FerricStoreClient#valuePut(Object, String, String,
         *     String, Long)}
         * @return this builder
         */
        public Builder valueRef(String name, String ref) {
            this.valueRefs.put(name, ref);
            return this;
        }

        /**
         * Gives every child named values that are stored already, in the partition of the children.
         *
         * @param valueRefs the references by name
         * @return this builder
         */
        public Builder valueRefs(Map<String, String> valueRefs) {
            this.valueRefs.putAll(valueRefs);
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970; 0 means the clock of the server
         * @return this builder
         */
        public Builder nowMs(long value) {
            this.nowMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link
         *     FerricStoreClient#spawnChildren(SpawnChildrenOptions)}
         */
        public SpawnChildrenOptions build() {
            return new SpawnChildrenOptions(
                    parentFlowId,
                    children,
                    partitionKey,
                    leaseToken,
                    fencingToken,
                    groupId,
                    waitMode,
                    waitState,
                    success,
                    failure,
                    fromState,
                    onChildFailed,
                    onParentClosed,
                    maxActiveMs,
                    Map.copyOf(values),
                    Map.copyOf(valueRefs),
                    nowMs);
        }
    }
}
