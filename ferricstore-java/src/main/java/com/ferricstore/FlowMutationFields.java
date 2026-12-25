package com.ferricstore;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Changes to the attributes and named values of a Flow, made in the same step that moves or ends
 * it.
 *
 * <p>So a step records what it found out and moves on together, or not at all. Pass it to {@code
 * mutationFields(...)} of the options of a transition, completion, retry, failure or cancellation.
 *
 * <p>The parcel is packed: note the carrier, and replace the label:
 *
 * <pre>{@code
 * FlowMutationFields packed = FlowMutationFields.builder()
 *         .attributeMerge("carrier", "dhl")
 *         .overrideValue("label")
 *         .build();
 * for (FlowRecord order : client.claimDue(ClaimDueOptions.builder("ship-order", "w1").build())) {
 *     client.transition(TransitionOptions.builder(
 *                     order.id(), "running", "packed", order.leaseToken(), order.fencingToken())
 *             .partitionKey(order.partitionKey())
 *             .value("label", "box 12")
 *             .mutationFields(packed)
 *             .build());
 * }
 * }</pre>
 *
 * @param attributesMerge attributes to set; the others stay as they are
 * @param attributesDelete attributes to remove
 * @param stateMeta facts about the state the Flow goes to
 * @param dropValues named values to remove
 * @param overrideValues named values that may be replaced
 */
public record FlowMutationFields(
        Map<String, ?> attributesMerge,
        List<String> attributesDelete,
        Map<String, ?> stateMeta,
        List<String> dropValues,
        List<String> overrideValues) {
    private static final FlowMutationFields EMPTY =
            new FlowMutationFields(Map.of(), List.of(), Map.of(), List.of(), List.of());

    /** Copies the maps and lists, so a later change to yours has no effect. */
    public FlowMutationFields {
        attributesMerge = ImmutableCopies.map(attributesMerge);
        attributesDelete = ImmutableCopies.list(attributesDelete);
        stateMeta = ImmutableCopies.map(stateMeta);
        dropValues = ImmutableCopies.list(dropValues);
        overrideValues = ImmutableCopies.list(overrideValues);
    }

    /**
     * No changes. Option classes use it when you set nothing.
     *
     * <pre>{@code
     * FlowMutationFields nothing = FlowMutationFields.empty();
     * }</pre>
     *
     * @return the same empty object every time
     */
    public static FlowMutationFields empty() {
        return EMPTY;
    }

    /**
     * Starts a set of changes.
     *
     * <pre>{@code
     * FlowMutationFields.builder().attributeMerge("carrier", "dhl").build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects changes for {@link FlowMutationFields}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * FlowMutationFields.builder()
     *         .attributeMerge("carrier", "dhl")
     *         .attributeDelete("needs-packing")
     *         .stateMeta("packed-by", "Bo")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final Map<String, Object> attributesMerge = new LinkedHashMap<>();
        private final List<String> attributesDelete = new ArrayList<>();
        private final Map<String, Object> stateMeta = new LinkedHashMap<>();
        private final List<String> dropValues = new ArrayList<>();
        private final List<String> overrideValues = new ArrayList<>();

        private Builder() {}

        /**
         * Sets one attribute and keeps the others.
         *
         * @param name the attribute
         * @param value a text, number or boolean up to 256 bytes, or a list of up to 16 texts
         * @return this builder
         * @throws IllegalArgumentException if the name is blank
         */
        public Builder attributeMerge(String name, Object value) {
            attributesMerge.put(requireName(name, "attribute"), value);
            return this;
        }

        /**
         * Sets several attributes and keeps the others.
         *
         * @param values names and values
         * @return this builder
         * @throws IllegalArgumentException if a name is blank
         */
        public Builder attributesMerge(Map<String, ?> values) {
            values.forEach(this::attributeMerge);
            return this;
        }

        /**
         * Removes one attribute.
         *
         * @param name the attribute; nothing happens if the Flow does not have it
         * @return this builder
         * @throws IllegalArgumentException if the name is blank
         */
        public Builder attributeDelete(String name) {
            attributesDelete.add(requireName(name, "attribute"));
            return this;
        }

        /**
         * Removes several attributes.
         *
         * @param names the attributes
         * @return this builder
         * @throws IllegalArgumentException if a name is blank
         */
        public Builder attributesDelete(List<String> names) {
            names.forEach(this::attributeDelete);
            return this;
        }

        /**
         * Adds one fact about the state the Flow goes to, such as {@code packed-by} = {@code Bo}.
         * Facts about earlier states stay.
         *
         * @param state the name of the fact, not of a state
         * @param value a text, number or boolean
         * @return this builder
         * @throws IllegalArgumentException if the name is blank
         */
        public Builder stateMeta(String state, Object value) {
            stateMeta.put(requireName(state, "state"), value);
            return this;
        }

        /**
         * Adds several facts about the state the Flow goes to.
         *
         * @param values the names of the facts and their values
         * @return this builder
         * @throws IllegalArgumentException if a name is blank
         */
        public Builder stateMeta(Map<String, ?> values) {
            values.forEach(this::stateMeta);
            return this;
        }

        /**
         * Removes one named value that later steps no longer need.
         *
         * @param name the named value
         * @return this builder
         * @throws IllegalArgumentException if the name is blank
         */
        public Builder dropValue(String name) {
            dropValues.add(requireName(name, "value"));
            return this;
        }

        /**
         * Removes several named values.
         *
         * @param names the named values
         * @return this builder
         * @throws IllegalArgumentException if a name is blank
         */
        public Builder dropValues(List<String> names) {
            names.forEach(this::dropValue);
            return this;
        }

        /**
         * Allows one named value to be replaced. Without this, storing something else under a name
         * that is taken is refused, so two workers cannot overwrite each other unnoticed.
         *
         * @param name the named value; give its new content with {@code value(...)} of the options
         * @return this builder
         * @throws IllegalArgumentException if the name is blank
         */
        public Builder overrideValue(String name) {
            overrideValues.add(requireName(name, "value"));
            return this;
        }

        /**
         * Allows several named values to be replaced.
         *
         * @param names the named values
         * @return this builder
         * @throws IllegalArgumentException if a name is blank
         */
        public Builder overrideValues(List<String> names) {
            names.forEach(this::overrideValue);
            return this;
        }

        /**
         * Makes the set of changes.
         *
         * @return the changes, ready for {@code mutationFields(...)} of an options builder
         */
        public FlowMutationFields build() {
            return new FlowMutationFields(
                    attributesMerge, attributesDelete, stateMeta, dropValues, overrideValues);
        }
    }

    private static String requireName(String value, String label) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(label + " name must not be blank");
        }
        return value;
    }
}
