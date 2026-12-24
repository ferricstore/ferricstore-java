package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Many new Flows of one type, created with one request. Use it for imports and nightly jobs: a
 * thousand Flows cost little more than one.
 *
 * <p>The settings here hold for every Flow; an item can only have its own payload, partition, named
 * values and time limit.
 *
 * <p>One reminder mail for each customer:
 *
 * <pre>{@code
 * List<CreateItem> mails = List.of(
 *         new CreateItem("reminder-ada", Map.of("to", "ada@example.com")),
 *         new CreateItem("reminder-bob", Map.of("to", "bob@example.com")));
 * client.createMany(CreateManyOptions.builder("send-email", mails)
 *         .attribute("campaign", "april")
 *         .build());
 * }</pre>
 *
 * @param partitionKey the partition of all Flows; {@code null} takes the partition of each item, or
 *     lets the server choose
 * @param items the Flows, up to 100,000
 * @param type the kind of work
 * @param state the state they start in; {@code queued} when {@code null}
 * @param runAtMs not to be claimed before this time, in milliseconds since 1970; 0 means now
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param priority 0, 1 or 2; a higher one is claimed first. {@code null} means 0
 * @param idempotent {@code true} accepts Flows that exist already with the same content
 * @param independent {@code true} decides each Flow on its own; otherwise one that is refused can
 *     refuse others
 * @param retentionTtlMs how long to keep each Flow after it has ended, in milliseconds
 * @param maxActiveMs give up on each Flow this long after it was created
 * @param attributes facts to filter and count by
 * @param stateMeta facts about the state they start in
 * @param values named values that every Flow gets
 * @param valueRefs named values by reference that every Flow gets
 */
public record CreateManyOptions(
        String partitionKey,
        List<CreateItem> items,
        String type,
        String state,
        long runAtMs,
        long nowMs,
        Long priority,
        Boolean idempotent,
        Boolean independent,
        Long retentionTtlMs,
        MaxActiveMs maxActiveMs,
        Map<String, ?> attributes,
        Map<String, ?> stateMeta,
        Map<String, ?> values,
        Map<String, String> valueRefs) {
    /** Copies the list and the maps, so a later change to yours has no effect. */
    public CreateManyOptions {
        items = ImmutableCopies.list(items);
        attributes = ImmutableCopies.map(attributes);
        stateMeta = ImmutableCopies.map(stateMeta);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
    }

    /**
     * Starts the description of many new Flows.
     *
     * <pre>{@code
     * CreateManyOptions mails = CreateManyOptions.builder(
     *         "send-email", List.of(new CreateItem("reminder-ada", "ada@example.com"))).build();
     * client.createMany(mails);
     * }</pre>
     *
     * @param type the kind of work; workers claim by type
     * @param items the Flows, up to 100,000. With an empty list nothing is sent
     * @return a new builder
     */
    public static Builder builder(String type, List<CreateItem> items) {
        return new Builder(type, items);
    }

    /**
     * Collects the settings for {@link CreateManyOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <p>All Flows of one customer, either all created or none:
     *
     * <pre>{@code
     * CreateManyOptions.builder("send-email", List.of(
     *                 new CreateItem("welcome-7", "welcome"),
     *                 new CreateItem("tips-7", "tips")))
     *         .partitionKey("customer-7")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String type;
        private final List<CreateItem> items;
        private String partitionKey;
        private String state = "queued";
        private long runAtMs;
        private long nowMs;
        private Long priority;
        private Boolean idempotent;
        private Boolean independent;
        private Long retentionTtlMs;
        private MaxActiveMs maxActiveMs;
        private final Map<String, Object> attributes = new LinkedHashMap<>();
        private final Map<String, Object> stateMeta = new LinkedHashMap<>();
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();

        private Builder(String type, List<CreateItem> items) {
            this.type = type;
            this.items = List.copyOf(items);
        }

        /**
         * Puts all Flows into one partition. Only then is the whole request all or nothing.
         *
         * @param value the partition key; {@code null} takes the partition of each item, or lets
         *     the server choose when no item has one. If one item has a partition, all need one
         * @return this builder
         */
        public Builder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        /**
         * The state all Flows start in. The default is {@code queued}.
         *
         * @param value up to 64 bytes; not {@code running}
         * @return this builder
         */
        public Builder state(String value) {
            this.state = value;
            return this;
        }

        // CPD-OFF -- The fluent single-create and bulk-create APIs intentionally stay symmetric.
        /**
         * Holds all Flows back until a time.
         *
         * @param value milliseconds since 1970; 0 means now
         * @return this builder
         */
        public Builder runAtMs(long value) {
            this.runAtMs = value;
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
         * Lets these Flows overtake others of their type. A nightly import leaves it at 0, so that
         * urgent work still comes first.
         *
         * @param value 0 (the default), 1 or 2; a higher one is claimed first
         * @return this builder
         */
        public Builder priority(long value) {
            this.priority = value;
            return this;
        }

        /**
         * Accepts Flows that exist already with the same content, so an import that broke off can
         * be repeated as a whole.
         *
         * @param value {@code true} to accept them; the default is {@code false}
         * @return this builder
         */
        public Builder idempotent(boolean value) {
            this.idempotent = value;
            return this;
        }

        /**
         * Decides each Flow on its own: those that are fine are created, also when others are
         * refused. {@link FerricStoreClient#createMany(CreateManyOptions)} then returns a list with
         * one answer for each.
         *
         * @param value {@code true} to decide one by one; the default is {@code false}
         * @return this builder
         */
        public Builder independent(boolean value) {
            this.independent = value;
            return this;
        }

        /**
         * How long each Flow can still be read after it has ended.
         *
         * @param value milliseconds; without it the policy of the type counts, otherwise 7 days
         * @return this builder
         */
        public Builder retentionTtlMs(long value) {
            this.retentionTtlMs = value;
            return this;
        }

        /**
         * Gives up on each Flow that has not ended this long after it was created. An item can have
         * a limit of its own.
         *
         * @param value 1 to 31,536,000,000 milliseconds (one year)
         * @return this builder
         * @throws IllegalArgumentException if the number is out of range
         */
        public Builder maxActiveMs(long value) {
            this.maxActiveMs = MaxActiveMs.of(value);
            return this;
        }

        /**
         * Gives up on each Flow after a time, or never.
         *
         * @param value the limit, or {@code null} for the policy of the type
         * @return this builder
         */
        public Builder maxActiveMs(MaxActiveMs value) {
            this.maxActiveMs = value;
            return this;
        }

        /**
         * Adds one fact that every Flow gets, such as the name of the import, to find them together
         * later.
         *
         * @param name up to 64 bytes
         * @param value a text, number or boolean up to 256 bytes, or a list of up to 16 texts
         * @return this builder
         */
        public Builder attribute(String name, Object value) {
            this.attributes.put(name, value);
            return this;
        }

        /**
         * Adds several facts that every Flow gets.
         *
         * @param values names and values
         * @return this builder
         */
        public Builder attributes(Map<String, ?> values) {
            this.attributes.putAll(values);
            return this;
        }

        /**
         * Adds one fact about the state the Flows start in, such as {@code source} = {@code
         * april-import}.
         *
         * @param state the name of the fact, not of a state
         * @param value a text, number or boolean
         * @return this builder
         */
        public Builder stateMeta(String state, Object value) {
            this.stateMeta.put(state, value);
            return this;
        }

        /**
         * Adds several facts about the state the Flows start in.
         *
         * @param values the names of the facts and their values
         * @return this builder
         */
        public Builder stateMeta(Map<String, ?> values) {
            this.stateMeta.putAll(values);
            return this;
        }

        /**
         * Stores a named value with every Flow.
         *
         * <p><strong>It is left out when one of the items has named values of its own</strong> and
         * none has a time limit of its own. In that case give the value to each {@link CreateItem}.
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
         * Stores several named values with every Flow. They are left out when an item has named
         * values of its own; see {@link #value(String, Object)}.
         *
         * @param values names and values
         * @return this builder
         */
        public Builder values(Map<String, ?> values) {
            this.values.putAll(values);
            return this;
        }

        /**
         * Gives every Flow a named value that is stored already: the way to share one large input.
         * The value must be in the partition of the Flows. It is left out when an item has named
         * values of its own; see {@link #value(String, Object)}.
         *
         * @param name the name in each Flow
         * @param ref the {@code ref} that {@link FerricStoreClient#valuePut(Object, String, String,
         *     String, Long)} returned
         * @return this builder
         */
        public Builder valueRef(String name, String ref) {
            this.valueRefs.put(name, ref);
            return this;
        }

        /**
         * Gives every Flow several named values that are stored already, in the partition of the
         * Flows. They are left out when an item has named values of its own; see {@link
         * #value(String, Object)}.
         *
         * @param valueRefs names and references
         * @return this builder
         */
        public Builder valueRefs(Map<String, String> valueRefs) {
            this.valueRefs.putAll(valueRefs);
            return this;
        }

        // CPD-ON

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#createMany(CreateManyOptions)}
         */
        public CreateManyOptions build() {
            return new CreateManyOptions(
                    partitionKey,
                    items,
                    type,
                    state,
                    runAtMs,
                    nowMs,
                    priority,
                    idempotent,
                    independent,
                    retentionTtlMs,
                    maxActiveMs,
                    Map.copyOf(attributes),
                    Map.copyOf(stateMeta),
                    Map.copyOf(values),
                    Map.copyOf(valueRefs));
        }
    }
}
