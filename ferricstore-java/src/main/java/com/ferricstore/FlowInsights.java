package com.ferricstore;

import static com.ferricstore.CommandArgs.append;
import static com.ferricstore.CommandArgs.appendBool;
import static com.ferricstore.CommandArgs.args;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Counts Flows and lists what they can be filtered by, for a dashboard. Get it with {@link
 * FerricStoreClient#flowInsights()}. To find single Flows use {@link
 * FerricStoreClient#flowQuery(String, Map)}.
 *
 * <p>How many orders of the shop wait to be packed?
 *
 * <pre>{@code
 * Map<String, Object> waiting = client.flowInsights().stats("ship-order",
 *         FlowInsights.StatsOptions.builder().state("paid").partitionKey("customer-7").build());
 * System.out.println(waiting.get("count") + " orders to pack");
 * }</pre>
 */
public final class FlowInsights {
    private final CommandExecutor executor;

    FlowInsights(CommandExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    /**
     * Counts the Flows of a type in one state. To see at once how many of a queue wait, run and
     * have ended use {@link FerricStoreClient#flowInfo(String)}.
     *
     * <p>Failed tickets of the region "eu":
     *
     * <pre>{@code
     * Map<String, Object> failed = client.flowInsights().stats("ticket",
     *         FlowInsights.StatsOptions.builder().state("failed").attribute("region", "eu").build());
     * if ((Long) failed.get("count") > 10) {
     *     System.err.println("many failed tickets in eu");
     * }
     * }</pre>
     *
     * @param type the kind of work
     * @param options which Flows to count; {@code null} counts the {@code queued} Flows without a
     *     partition
     * @return {@code type}, {@code state}, {@code attributes} and {@code count}, which is a {@link
     *     Long}
     * @throws IllegalArgumentException if the type is blank
     */
    public Map<String, Object> stats(String type, StatsOptions options) {
        FlowValidation.requireText(type, "flow type");
        StatsOptions effective = options == null ? StatsOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.STATS.wireName(), type);
        appendReadOptions(command, effective.read());
        effective
                .attributes()
                .forEach(
                        (name, value) -> {
                            command.add("ATTRIBUTE");
                            command.add(name);
                            command.add(value);
                        });
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Lists the attributes you can filter a type by, and how many Flows have each. Use it to fill
     * the filter menu of a dashboard.
     *
     * <p>Only attributes that the type's policy names are listed; see {@link
     * FlowPolicyOptions.Builder#indexedAttributes(List)}.
     *
     * <pre>{@code
     * for (Map<String, Object> attribute : client.flowInsights().attributes("ticket", null)) {
     *     String name = new String((byte[]) attribute.get("name"), StandardCharsets.UTF_8);
     *     System.out.println(name + ": " + attribute.get("count"));
     * }
     * }</pre>
     *
     * @param type the kind of work
     * @param options which Flows to look at; {@code null} looks at the {@code queued} Flows without
     *     a partition
     * @return one map for each attribute, with {@code name} and {@code count}; empty when there is
     *     none
     */
    public List<Map<String, Object>> attributes(String type, ReadOptions options) {
        FlowValidation.requireText(type, "flow type");
        List<Object> command = args(FlowCommand.ATTRIBUTES.wireName(), type);
        appendReadOptions(command, options == null ? ReadOptions.builder().build() : options);
        return Resp.maps(executor.execute(command));
    }

    /**
     * Lists the values an attribute has, and how many Flows have each.
     *
     * <pre>{@code
     * for (Map<String, Object> region : client.flowInsights().attributeValues("ticket", "region",
     *         FlowInsights.ReadOptions.builder().state("any").build())) {
     *     String name = new String((byte[]) region.get("value"), StandardCharsets.UTF_8);
     *     System.out.println(name + ": " + region.get("count"));
     * }
     * }</pre>
     *
     * @param type the kind of work
     * @param attribute the attribute; it must be one that the type's policy names
     * @param options which Flows to look at; {@code null} looks at the {@code queued} Flows without
     *     a partition
     * @return one map for each value, with {@code value} and {@code count}; empty when there is
     *     none
     */
    public List<Map<String, Object>> attributeValues(
            String type, String attribute, ReadOptions options) {
        FlowValidation.requireText(type, "flow type");
        FlowValidation.requireText(attribute, "flow attribute");
        List<Object> command = args(FlowCommand.ATTRIBUTE_VALUES.wireName(), type, attribute);
        appendReadOptions(command, options == null ? ReadOptions.builder().build() : options);
        return Resp.maps(executor.execute(command));
    }

    /**
     * Lists the indexes that queries can use, to understand why a query is refused or slow.
     *
     * <pre>{@code
     * System.out.println(client.flowInsights().queryIndexes().keySet());
     * }</pre>
     *
     * @return {@code indexes} and facts about them. Text in the answer is undecoded {@code byte[]}.
     * @throws FlowQueryException if the server refuses the request
     */
    public Map<String, Object> queryIndexes() {
        return queryIndexes(null);
    }

    /**
     * Reads one index that queries can use.
     *
     * <pre>{@code
     * Map<String, Object> all = client.flowInsights().queryIndexes();
     * System.out.println(all.get("indexes"));
     * }</pre>
     *
     * @param indexId the id of an index, from {@link #queryIndexes()}; {@code null} for all
     * @return {@code indexes} and facts about them. Text in the answer is undecoded {@code byte[]}.
     * @throws IllegalArgumentException if the id has characters that an id cannot have
     * @throws FlowQueryException if there is no such index
     */
    public Map<String, Object> queryIndexes(String indexId) {
        List<Object> command = args(FlowCommand.QUERY_INDEXES.wireName());
        if (indexId != null) {
            FlowValidation.requireText(indexId, "query index id");
            if (indexId.length() > 128 || !indexId.matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")) {
                throw new IllegalArgumentException("query index id has an invalid format");
            }
            command.add(indexId);
        }
        try {
            return Resp.parseKv(executor.execute(command));
        } catch (RuntimeException error) {
            throw FlowQueryException.translate(error);
        }
    }

    private static void appendReadOptions(List<Object> command, ReadOptions options) {
        append(command, "STATE", options.state());
        append(command, "PARTITION", options.partitionKey());
        append(command, "COUNT", options.count());
        appendBool(command, "CONSISTENT_PROJECTION", options.consistentProjection());
    }

    /**
     * Which Flows to look at when listing attributes.
     *
     * <pre>{@code
     * FlowInsights.ReadOptions.builder().state("any").partitionKey("eu").count(20).build();
     * }</pre>
     *
     * @param state only Flows in this state; {@code any} for all; {@code null} means {@code queued}
     * @param partitionKey only Flows of this partition; {@code null} for those created without one
     * @param count how many attributes or values at most, up to 1,000; {@code null} means 100
     * @param consistentProjection whether FerricStore (Elixir) first waits until every change so
     *     far is counted; {@code null} means no
     */
    public record ReadOptions(
            String state, String partitionKey, Integer count, Boolean consistentProjection) {
        /**
         * Checks the values.
         *
         * @throws IllegalArgumentException if a text is blank or {@code count} is not positive
         */
        public ReadOptions {
            if (state != null) {
                FlowValidation.requireText(state, "state");
            }
            if (partitionKey != null) {
                FlowValidation.requireText(partitionKey, "partition key");
            }
            if (count != null) {
                FlowValidation.requirePositive(count, "count");
            }
        }

        /**
         * Starts the description.
         *
         * <pre>{@code
         * FlowInsights.ReadOptions.builder().state("failed").build();
         * }</pre>
         *
         * @return a new builder for {@code queued} Flows without a partition
         */
        public static ReadOptionsBuilder builder() {
            return new ReadOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link ReadOptions}. Every method returns the builder, so calls can
     * be chained.
     *
     * <pre>{@code
     * FlowInsights.ReadOptions.builder().state("any").count(20).build();
     * }</pre>
     */
    public static final class ReadOptionsBuilder {
        private String state;
        private String partitionKey;
        private Integer count;
        private Boolean consistentProjection;

        private ReadOptionsBuilder() {}

        /**
         * Looks at the Flows of one state.
         *
         * @param value the state; {@code any} for all. Without this only {@code queued} Flows count
         * @return this builder
         */
        public ReadOptionsBuilder state(String value) {
            state = value;
            return this;
        }

        /**
         * Looks at one partition.
         *
         * @param value the partition key; without this only Flows created without one count
         * @return this builder
         */
        public ReadOptionsBuilder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * How many attributes or values to list at most.
         *
         * @param value up to 1,000; the default is 100
         * @return this builder
         */
        public ReadOptionsBuilder count(int value) {
            count = value;
            return this;
        }

        /**
         * Whether FerricStore (Elixir) first waits until every change so far is counted. It makes
         * no difference on ferricstore2.
         *
         * @param value {@code true} to wait
         * @return this builder
         */
        public ReadOptionsBuilder consistentProjection(boolean value) {
            consistentProjection = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowInsights#attributes(String, ReadOptions)} and
         *     {@link FlowInsights#attributeValues(String, String, ReadOptions)}
         */
        public ReadOptions build() {
            return new ReadOptions(state, partitionKey, count, consistentProjection);
        }
    }

    /**
     * Which Flows to count.
     *
     * <pre>{@code
     * FlowInsights.StatsOptions.builder().state("any").attribute("region", "eu").build();
     * }</pre>
     *
     * @param read the state and partition
     * @param attributes only Flows with these attributes
     */
    public record StatsOptions(ReadOptions read, Map<String, ?> attributes) {
        /** Fills in what is missing and copies the map. */
        public StatsOptions {
            read = read == null ? ReadOptions.builder().build() : read;
            attributes = ImmutableCopies.map(attributes);
        }

        /**
         * Starts the description.
         *
         * <pre>{@code
         * FlowInsights.StatsOptions.builder().state("failed").build();
         * }</pre>
         *
         * @return a new builder for {@code queued} Flows without a partition
         */
        public static StatsOptionsBuilder builder() {
            return new StatsOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link StatsOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * FlowInsights.StatsOptions.builder()
     *         .state("open")
     *         .partitionKey("customer-7")
     *         .attribute("plan", "pro")
     *         .build();
     * }</pre>
     */
    public static final class StatsOptionsBuilder {
        private String state;
        private String partitionKey;
        private Integer count;
        private Boolean consistentProjection;
        private final Map<String, Object> attributes = new LinkedHashMap<>();

        private StatsOptionsBuilder() {}

        /**
         * Counts the Flows of one state.
         *
         * @param value the state; without this {@code queued}. {@code any} counts all states and
         *     needs an {@link #attribute(String, Object)}
         * @return this builder
         */
        public StatsOptionsBuilder state(String value) {
            state = value;
            return this;
        }

        /**
         * Counts the Flows of one partition.
         *
         * @param value the partition key; without this only Flows created without one count
         * @return this builder
         */
        public StatsOptionsBuilder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * Of no use for counting: the server ignores it here.
         *
         * @param value a positive number
         * @return this builder
         */
        public StatsOptionsBuilder count(int value) {
            count = value;
            return this;
        }

        /**
         * Whether FerricStore (Elixir) first waits until every change so far is counted. It makes
         * no difference on ferricstore2.
         *
         * @param value {@code true} to wait
         * @return this builder
         */
        public StatsOptionsBuilder consistentProjection(boolean value) {
            consistentProjection = value;
            return this;
        }

        /**
         * Counts only Flows with this attribute. Call it again to ask for more.
         *
         * @param name an attribute that the type's policy names
         * @param value the value it must have
         * @return this builder
         */
        public StatsOptionsBuilder attribute(String name, Object value) {
            FlowValidation.requireText(name, "attribute name");
            attributes.put(name, value);
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowInsights#stats(String, StatsOptions)}
         * @throws IllegalArgumentException if a text is blank or the count is not positive
         */
        public StatsOptions build() {
            return new StatsOptions(
                    new ReadOptions(state, partitionKey, count, consistentProjection), attributes);
        }
    }
}
