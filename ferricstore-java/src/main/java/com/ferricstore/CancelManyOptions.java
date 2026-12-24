package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Ends many Flows because nobody wants them any more, with one request. See {@link
 * FerricStoreClient#cancelMany(CancelManyOptions)}.
 *
 * <p>The sale is over, so the mails that still wait are pointless:
 *
 * <pre>{@code
 * List<FencedItem> waiting = client.list("promo-email", "queued", "april-sale", 100).stream()
 *         .map(mail -> new FencedItem(mail.id(), mail.fencingToken(), mail.partitionKey()))
 *         .toList();
 * client.cancelMany(CancelManyOptions.builder(waiting)
 *         .reason("the sale is over")
 *         .independent(true)
 *         .build());
 * }</pre>
 *
 * @param partitionKey the partition of all Flows; {@code null} takes the partition of each item
 * @param items the Flows with their fencing tokens
 * @param reason why, the same for all of them
 * @param ttlMs keep the Flows this long from now, in milliseconds; {@code null} means their
 *     retention
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param independent {@code true} decides each Flow on its own; otherwise one refused Flow refuses
 *     all of its partition
 * @param values named values to store with the Flow in the same step
 * @param valueRefs named values to store by reference in the same step
 * @param mutationFields changes to attributes and named values in the same step; {@code null} for
 *     none
 */
public record CancelManyOptions(
        String partitionKey,
        List<FencedItem> items,
        Object reason,
        Long ttlMs,
        long nowMs,
        Boolean independent,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        FlowMutationFields mutationFields) {
    /** Copies the list and the maps, so a later change to yours has no effect. */
    public CancelManyOptions {
        items = ImmutableCopies.list(items);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        mutationFields = mutationFields == null ? FlowMutationFields.empty() : mutationFields;
    }

    /**
     * Starts the description of a cancellation of many Flows.
     *
     * <pre>{@code
     * CancelManyOptions.builder(List.of(new FencedItem("mail-1", 0, "april-sale"))).build();
     * }</pre>
     *
     * @param items the Flows with their fencing tokens. A lease token in an item is not sent, so a
     *     Flow that a worker holds is refused: cancel it with {@link
     *     FerricStoreClient#cancel(CancelOptions)}. With an empty list nothing is sent
     * @return a new builder
     */
    public static Builder builder(List<FencedItem> items) {
        return new Builder(items);
    }

    /**
     * Collects the settings for {@link CancelManyOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * CancelManyOptions.builder(List.of(new FencedItem("mail-1", 0, "april-sale")))
     *         .reason("the sale is over")
     *         .independent(true)
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final List<FencedItem> items;
        private String partitionKey;
        private Object reason;
        private Long ttlMs;
        private long nowMs;
        private Boolean independent;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private FlowMutationFields mutationFields = FlowMutationFields.empty();

        private Builder(List<FencedItem> items) {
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
            this.partitionKey = value;
            return this;
        }

        /**
         * Why the Flows are cancelled, kept with each of them.
         *
         * @param value any object your codec can encode; {@code null} for none
         * @return this builder
         */
        public Builder reason(Object value) {
            this.reason = value;
            return this;
        }

        /**
         * How long the cancelled Flows can still be read, counted from now.
         *
         * @param value milliseconds; without it the retention of each Flow counts
         * @return this builder
         */
        public Builder ttlMs(long value) {
            this.ttlMs = value;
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
            this.nowMs = value;
            return this;
        }

        /**
         * Decides each Flow on its own, so one that a worker has just taken does not stop the
         * others from being cancelled. The call then returns a list with one answer for each.
         *
         * @param value {@code true} to decide one by one; the default is {@code false}
         * @return this builder
         */
        public Builder independent(boolean value) {
            this.independent = value;
            return this;
        }

        /**
         * Stores the same named value with every Flow in the same step.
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
         * Gives every Flow a named value that is stored already, in the same step. It must be in
         * the partition of the Flows.
         *
         * @param name the name in each Flow
         * @param ref the reference
         * @return this builder
         */
        public Builder valueRef(String name, String ref) {
            this.valueRefs.put(name, ref);
            return this;
        }

        /**
         * Changes attributes and named values of every Flow in the same step.
         *
         * @param value the changes
         * @return this builder
         */
        public Builder mutationFields(FlowMutationFields value) {
            mutationFields = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#cancelMany(CancelManyOptions)}
         */
        public CancelManyOptions build() {
            return new CancelManyOptions(
                    partitionKey,
                    items,
                    reason,
                    ttlMs,
                    nowMs,
                    independent,
                    Map.copyOf(values),
                    Map.copyOf(valueRefs),
                    mutationFields);
        }
    }
}
