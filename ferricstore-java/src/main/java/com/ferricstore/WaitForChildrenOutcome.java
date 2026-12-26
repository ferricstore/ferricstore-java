package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The Flow starts children and waits for them. {@link Outcomes#waitForChildren(List, String,
 * String, String)} makes a plain one; the {@link #builder(List, String, String, String) builder}
 * has more settings.
 *
 * <p>Starting the children and moving the parent to its waiting state is one step. So return this,
 * and do not call {@link FerricStoreClient#spawnChildren(SpawnChildrenOptions)} from a handler: a
 * fast child could end before the parent waits. Needs ferricstore2, or FerricStore 0.11.19 or
 * newer.
 *
 * <p>Make two sizes of a photo, then collect the results:
 *
 * <pre>{@code
 * Workflow photo = new WorkflowClient(client).workflow("prepare-photo", "received");
 * photo.state("received", ctx -> WaitForChildrenOutcome.builder(
 *                 List.of(
 *                         new ChildSpec(ctx.id() + "-small", "resize", Map.of("width", 200)),
 *                         new ChildSpec(ctx.id() + "-large", "resize", Map.of("width", 2000))),
 *                 "waiting-for-sizes", "resized", "resize-failed")
 *         .groupId("sizes")
 *         .build());
 * photo.state("resized", ctx -> Outcomes.complete(
 *         ctx.childResults("sizes").children().stream().map(ChildResult::result).toList()));
 * photo.state("resize-failed", ctx -> Outcomes.fail("a size could not be made"));
 * }</pre>
 *
 * @param children the children, at least one
 * @param waitState the state the Flow waits in
 * @param success the state it goes to when the wait is over
 * @param failure the state it goes to when a child failed and that counts
 * @param groupId the name of the group; {@code null} means {@code default}
 * @param waitMode {@code all} or {@code any}; {@code null} means {@code all}
 * @param onChildFailed {@code fail_parent} or {@code ignore}; {@code null} means {@code
 *     fail_parent}
 * @param onParentClosed {@code cancel_children} or {@code abandon_children}; {@code null} means
 *     {@code cancel_children}
 * @param maxActiveMs how long each child may take in all; {@code null} for what the type says
 * @param values named values for every child
 * @param valueRefs named values for every child that are stored already
 */
public record WaitForChildrenOutcome(
        List<ChildSpec> children,
        String waitState,
        String success,
        String failure,
        String groupId,
        String waitMode,
        String onChildFailed,
        String onParentClosed,
        MaxActiveMs maxActiveMs,
        Map<String, ?> values,
        Map<String, String> valueRefs)
        implements Outcome {
    /**
     * Checks the values and copies the collections.
     *
     * @throws IllegalArgumentException if there are no children, a state is blank or the mode is
     *     neither {@code all} nor {@code any}
     */
    public WaitForChildrenOutcome {
        children = ImmutableCopies.list(children);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        if (children.isEmpty()) {
            throw new IllegalArgumentException("waitForChildren requires at least one child");
        }
        requireState("waitState", waitState);
        requireState("success", success);
        requireState("failure", failure);
        if (groupId == null || groupId.isBlank()) {
            groupId = "default";
        }
        if (waitMode == null || waitMode.isBlank()) {
            waitMode = "all";
        }
        if (!"all".equals(waitMode) && !"any".equals(waitMode)) {
            throw new IllegalArgumentException("waitForChildren waitMode must be all or any");
        }
    }

    /**
     * Starts the description.
     *
     * <p>Three translators, the first answer counts:
     *
     * <pre>{@code
     * WorkflowHandler ask = page -> WaitForChildrenOutcome.builder(
     *                 List.of(
     *                         new ChildSpec(page.id() + "-a", "translate", page.payload()),
     *                         new ChildSpec(page.id() + "-b", "translate", page.payload())),
     *                 "translating", "translated", "untranslated")
     *         .waitMode("any")
     *         .onChildFailed("ignore")
     *         .build();
     * }</pre>
     *
     * @param children the children, at least one
     * @param waitState the state the Flow waits in; no worker should claim it
     * @param success the state it goes to when the wait is over; register a handler for it
     * @param failure the state it goes to when a child failed and that counts; register a handler
     *     for it
     * @return a new builder that waits for all children
     */
    public static Builder builder(
            List<ChildSpec> children, String waitState, String success, String failure) {
        return new Builder(children, waitState, success, failure);
    }

    private static void requireState(String name, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("waitForChildren requires " + name);
        }
    }

    WaitForChildrenOutcome withEncoded(List<ChildSpec> nextChildren, Map<String, ?> nextValues) {
        return new WaitForChildrenOutcome(
                nextChildren,
                waitState,
                success,
                failure,
                groupId,
                waitMode,
                onChildFailed,
                onParentClosed,
                maxActiveMs,
                nextValues,
                valueRefs);
    }

    SpawnChildrenOptions spawnOptions(ClaimedItem claim) {
        SpawnChildrenOptions.Builder builder =
                SpawnChildrenOptions.builder(claim.id(), children)
                        .partitionKey(claim.partitionKey())
                        .leaseToken(claim.leaseToken())
                        .fencingToken(claim.fencingToken())
                        .groupId(groupId)
                        .waitMode(waitMode)
                        .waitState(waitState)
                        .success(success)
                        .failure(failure)
                        .onChildFailed(onChildFailed)
                        .onParentClosed(onParentClosed)
                        .maxActiveMs(maxActiveMs)
                        .values(values)
                        .valueRefs(valueRefs);
        return builder.build();
    }

    /**
     * Collects the settings for {@link WaitForChildrenOutcome}. Every method returns the builder,
     * so calls can be chained.
     *
     * <pre>{@code
     * WaitForChildrenOutcome.builder(
     *                 List.of(new ChildSpec("order-1001-rome", "pack-parcel", "lamp")),
     *                 "packing", "packed", "needs-help")
     *         .groupId("parcels")
     *         .values(Map.of("carrier", "north-post"))
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final List<ChildSpec> children;
        private final String waitState;
        private final String success;
        private final String failure;
        private String groupId = "default";
        private String waitMode = "all";
        private String onChildFailed;
        private String onParentClosed;
        private MaxActiveMs maxActiveMs;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();

        private Builder(
                List<ChildSpec> children, String waitState, String success, String failure) {
            this.children = children;
            this.waitState = waitState;
            this.success = success;
            this.failure = failure;
        }

        /**
         * Names the group, so a Flow can have several, one after another, and {@link
         * WorkflowContext#childResults(String)} can read each.
         *
         * @param value up to 128 bytes; the default is {@code default}
         * @return this builder
         */
        public Builder groupId(String value) {
            this.groupId = value;
            return this;
        }

        /**
         * What the Flow waits for.
         *
         * @param value {@code all} (the default): until every child has ended; {@code any}: until
         *     one has completed
         * @return this builder
         */
        public Builder waitMode(String value) {
            this.waitMode = value;
            return this;
        }

        /**
         * What one failed child means.
         *
         * @param value {@code fail_parent} (the default): the Flow goes to its failure state at
         *     once; {@code ignore}: a failed child counts as one that has ended
         * @return this builder
         */
        public Builder onChildFailed(String value) {
            this.onChildFailed = value;
            return this;
        }

        /**
         * What happens to the children when the Flow ends before them, for example because it was
         * cancelled.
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
         * Limits how long each child may take from its creation to its end.
         *
         * @param value the limit; {@code null} takes what the type says
         * @return this builder
         */
        public Builder maxActiveMs(MaxActiveMs value) {
            this.maxActiveMs = value;
            return this;
        }

        /**
         * Gives every child the same named values.
         *
         * @param value the values by name
         * @return this builder
         */
        public Builder values(Map<String, ?> value) {
            this.values.putAll(value);
            return this;
        }

        /**
         * Gives every child named values that are stored already, so a large text is stored once
         * for all. The values must be in the partition of the children.
         *
         * @param value the references by name
         * @return this builder
         */
        public Builder valueRefs(Map<String, String> value) {
            this.valueRefs.putAll(value);
            return this;
        }

        /**
         * Makes the decision.
         *
         * @return what the handler returns
         * @throws IllegalArgumentException if there are no children, a state is blank or the mode
         *     is neither {@code all} nor {@code any}
         */
        public WaitForChildrenOutcome build() {
            return new WaitForChildrenOutcome(
                    children,
                    waitState,
                    success,
                    failure,
                    groupId,
                    waitMode,
                    onChildFailed,
                    onParentClosed,
                    maxActiveMs,
                    values,
                    valueRefs);
        }
    }
}
