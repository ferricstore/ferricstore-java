package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * What a new Flow is: its id and type, the data to work on, when it may start, and how long it is
 * kept.
 *
 * <p>Only the id and the type are needed. Everything else has a default that suits a queue.
 *
 * <p>An order that a warehouse worker picks up, but not before tomorrow:
 *
 * <pre>{@code
 * long tomorrow = Instant.now().plus(Duration.ofDays(1)).toEpochMilli();
 * client.create(CreateOptions.builder("order-1001", "ship-order")
 *         .payload(Map.of("address", "12 Elm Street"))
 *         .partitionKey("customer-7")
 *         .runAtMs(tomorrow)
 *         .build());
 * }</pre>
 *
 * @param id the Flow's name, up to 256 bytes; choose one that says what the work is, so the same
 *     work cannot start twice
 * @param type the kind of work, up to 128 bytes; workers claim by type
 * @param state the state it starts in; {@code queued} when {@code null}. It cannot be {@code
 *     running}
 * @param payload the input of the work, encoded by the client's codec
 * @param partitionKey the group it belongs to, such as a customer; {@code null} lets the server
 *     choose. A Flow created with one is only found with the same one
 * @param parentFlowId a note of the Flow it came from; for children that report back use {@link
 *     FerricStoreClient#spawnChildren(SpawnChildrenOptions)}
 * @param rootFlowId a note of the first Flow of the family; its own id when {@code null}
 * @param correlationId an id of your own, such as a request id, to find it by
 * @param runAtMs not to be claimed before this time, in milliseconds since 1970; 0 means now
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param priority 0, 1 or 2; a higher one is claimed first. {@code null} means 0
 * @param idempotent {@code true} accepts a second create with the same content
 * @param retentionTtlMs how long to keep the Flow after it has ended, in milliseconds; {@code null}
 *     means the policy of its type, otherwise 7 days
 * @param maxActiveMs give up on the Flow this long after it was created; {@code null} means the
 *     policy of its type
 * @param attributes facts to filter and count by, such as {@code region}
 * @param stateMeta facts about the state the Flow starts in
 * @param values named values stored beside the payload
 * @param valueRefs named values that are stored already, by their references
 * @param returnRecord {@code true} to get the {@link FlowRecord} back
 */
public record CreateOptions(
        String id,
        String type,
        String state,
        Object payload,
        String partitionKey,
        String parentFlowId,
        String rootFlowId,
        String correlationId,
        long runAtMs,
        long nowMs,
        Long priority,
        Boolean idempotent,
        Long retentionTtlMs,
        MaxActiveMs maxActiveMs,
        Map<String, ?> attributes,
        Map<String, ?> stateMeta,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        boolean returnRecord) {
    /** Copies the maps, so a later change to yours has no effect. */
    public CreateOptions {
        attributes = ImmutableCopies.map(attributes);
        stateMeta = ImmutableCopies.map(stateMeta);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
    }

    /**
     * Starts the description of a new Flow.
     *
     * <pre>{@code
     * CreateOptions order = CreateOptions.builder("order-1001", "ship-order")
     *         .payload(Map.of("address", "12 Elm Street"))
     *         .build();
     * client.create(order);
     * }</pre>
     *
     * @param id the Flow's name, up to 256 bytes; choose one that says what the work is, such as
     *     {@code order-1001}, so the same work cannot start twice
     * @param type the kind of work; workers claim by type
     * @return a new builder
     */
    public static Builder builder(String id, String type) {
        return new Builder(id, type);
    }

    /**
     * Collects the settings for {@link CreateOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <p>An urgent order that workers can be picked by region for:
     *
     * <pre>{@code
     * CreateOptions.builder("order-1002", "ship-order")
     *         .priority(2)
     *         .attribute("region", "eu")
     *         .correlationId("request-77")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String id;
        private final String type;
        private String state = "queued";
        private Object payload;
        private String partitionKey;
        private String parentFlowId;
        private String rootFlowId;
        private String correlationId;
        private long runAtMs;
        private long nowMs;
        private Long priority;
        private Boolean idempotent;
        private Long retentionTtlMs;
        private MaxActiveMs maxActiveMs;
        private final Map<String, Object> attributes = new LinkedHashMap<>();
        private final Map<String, Object> stateMeta = new LinkedHashMap<>();
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private boolean returnRecord;

        private Builder(String id, String type) {
            this.id = id;
            this.type = type;
        }

        /**
         * The state the Flow starts in. The default is {@code queued}, where every worker looks.
         *
         * <p>Use a state of your own when the work has steps, or when it has to wait for something
         * first: nobody claims a Flow in {@code waiting-for-payment} until a signal moves it on.
         *
         * @param value up to 64 bytes; not {@code running}, which only a claim gives
         * @return this builder
         */
        public Builder state(String value) {
            this.state = value;
            return this;
        }

        /**
         * The input of the work. Whoever claims the Flow gets it.
         *
         * <p>Keep it small, some kilobytes at most. For a large input that many Flows share, store
         * it once with {@link FerricStoreClient#valuePut(Object, String, String, String, Long)} and
         * give the reference with {@link #valueRef(String, String)}.
         *
         * @param value any object your codec can encode; {@code null} for none
         * @return this builder
         */
        public Builder payload(Object value) {
            this.payload = value;
            return this;
        }

        /**
         * The group the Flow belongs to, such as a customer or a tenant. Flows of one group can be
         * listed, counted, ordered and claimed on their own.
         *
         * <p><strong>Remember it.</strong> Every later command about this Flow needs the same key,
         * and a claim without a key does not see it: claim with this key or with {@code "ANY"}.
         *
         * @param value the partition key; {@code null} lets the server spread Flows evenly
         * @return this builder
         */
        public Builder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        /**
         * Notes which Flow this one came from, so {@link FerricStoreClient#byParent(String, String,
         * int)} finds it.
         *
         * <p>It is only a note. For children whose end moves the parent on, use {@link
         * FerricStoreClient#spawnChildren(SpawnChildrenOptions)}.
         *
         * @param value the id of the other Flow
         * @return this builder
         */
        public Builder parentFlowId(String value) {
            this.parentFlowId = value;
            return this;
        }

        /**
         * Notes the first Flow of a whole family, so {@link FerricStoreClient#byRoot(String,
         * String, int)} finds all of it.
         *
         * @param value the id of the first Flow; its own id when you leave this out
         * @return this builder
         */
        public Builder rootFlowId(String value) {
            this.rootFlowId = value;
            return this;
        }

        /**
         * An id of your own that ties the Flow to a request or a trace. {@link
         * FerricStoreClient#byCorrelation(String, String, int)} finds it again.
         *
         * @param value up to 256 bytes
         * @return this builder
         */
        public Builder correlationId(String value) {
            this.correlationId = value;
            return this;
        }

        /**
         * Holds the Flow back until a time, for example for a reminder. For work that comes back
         * again and again, use {@link FlowSchedules}.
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
         * Lets the Flow overtake others of its type. It cannot be used in a state that runs one at
         * a time ({@link FlowStateMode#FIFO}).
         *
         * @param value 0 (the default), 1 or 2; a higher one is claimed first
         * @return this builder
         */
        public Builder priority(long value) {
            this.priority = value;
            return this;
        }

        /**
         * Says that creating the Flow again with the same content is fine, so you can repeat the
         * call when the first answer got lost.
         *
         * <p>Without it a second create throws {@link FlowAlreadyExistsException}. With it, the
         * same id with <em>other</em> content is still refused, with a {@link FerricStoreException}
         * that says "idempotency conflict". The bytes count: see {@link JsonCodec} for maps.
         *
         * @param value {@code true} to accept the repeat; the default is {@code false}
         * @return this builder
         */
        public Builder idempotent(boolean value) {
            this.idempotent = value;
            return this;
        }

        /**
         * How long the Flow can still be read after it has ended. Then the server removes it, with
         * its values and history.
         *
         * @param value milliseconds; without it the policy of the type counts, otherwise 7 days
         * @return this builder
         */
        public Builder retentionTtlMs(long value) {
            this.retentionTtlMs = value;
            return this;
        }

        /**
         * Gives up on the Flow if it has not ended this long after it was created. It then ends as
         * {@code failed}, with the reason {@code max_active_ms}.
         *
         * <p>Use it for work that has no worth when it is late, such as a login code.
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
         * Gives up on the Flow after a time, or never. Use {@link MaxActiveMs#infinity()} to lift a
         * limit that the policy of the type sets.
         *
         * @param value the limit, or {@code null} for the policy of the type
         * @return this builder
         */
        public Builder maxActiveMs(MaxActiveMs value) {
            this.maxActiveMs = value;
            return this;
        }

        /**
         * Adds one fact to filter, count and query by, such as {@code region} = {@code eu}. Unlike
         * the payload, the server can look into it.
         *
         * @param name up to 64 bytes; a Flow can have 16 attributes
         * @param value a text, number or boolean up to 256 bytes, or a list of up to 16 texts
         * @return this builder
         */
        public Builder attribute(String name, Object value) {
            this.attributes.put(name, value);
            return this;
        }

        /**
         * Adds several facts to filter, count and query by. See {@link #attribute(String, Object)}.
         *
         * @param values names and values
         * @return this builder
         */
        public Builder attributes(Map<String, ?> values) {
            this.attributes.putAll(values);
            return this;
        }

        /**
         * Adds one fact about the state the Flow starts in, such as {@code reviewer} = {@code Ann}.
         * The server keeps such facts for each state separately.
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
         * Adds several facts about the state the Flow starts in.
         *
         * @param values the names of the facts and their values, each a text, number or boolean
         * @return this builder
         */
        public Builder stateMeta(Map<String, ?> values) {
            this.stateMeta.putAll(values);
            return this;
        }

        /**
         * Stores a named value beside the payload, such as {@code address}. Later steps can read it
         * alone, without loading everything.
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
         * Stores several named values beside the payload.
         *
         * @param values names and values
         * @return this builder
         */
        public Builder values(Map<String, ?> values) {
            this.values.putAll(values);
            return this;
        }

        /**
         * Gives the Flow a named value that is stored already, so many Flows can share one large
         * input. Value and Flow must have the same {@link #partitionKey(String)}.
         *
         * @param name the name in this Flow
         * @param ref the {@code ref} that {@link FerricStoreClient#valuePut(Object, String, String,
         *     String, Long)} returned
         * @return this builder
         */
        public Builder valueRef(String name, String ref) {
            this.valueRefs.put(name, ref);
            return this;
        }

        /**
         * Gives the Flow several named values that are stored already, in the same partition.
         *
         * @param valueRefs names and references
         * @return this builder
         */
        public Builder valueRefs(Map<String, String> valueRefs) {
            this.valueRefs.putAll(valueRefs);
            return this;
        }

        /**
         * Makes {@link FerricStoreClient#create(CreateOptions)} return the {@link FlowRecord}
         * instead of {@code OK}. It costs a second read.
         *
         * @param value {@code true} for the record; the default is {@code false}
         * @return this builder
         */
        public Builder returnRecord(boolean value) {
            this.returnRecord = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#create(CreateOptions)}
         */
        public CreateOptions build() {
            return new CreateOptions(
                    id,
                    type,
                    state,
                    payload,
                    partitionKey,
                    parentFlowId,
                    rootFlowId,
                    correlationId,
                    runAtMs,
                    nowMs,
                    priority,
                    idempotent,
                    retentionTtlMs,
                    maxActiveMs,
                    Map.copyOf(attributes),
                    Map.copyOf(stateMeta),
                    Map.copyOf(values),
                    Map.copyOf(valueRefs),
                    returnRecord);
        }
    }
}
