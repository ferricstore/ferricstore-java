package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A new Flow that you work on yourself, right away. See {@link
 * FerricStoreClient#startAndClaim(StartAndClaimOptions)}.
 *
 * <p>A chat turn that another worker can finish if this one crashes:
 *
 * <pre>{@code
 * FlowRecord turn = client.startAndClaim(
 *         StartAndClaimOptions.builder("chat-1-turn-1", "agent", "plan", "agent-7")
 *                 .payload("Book me a table")
 *                 .build());
 * client.complete(CompleteOptions.builder(turn.id(), turn.leaseToken(), turn.fencingToken())
 *         .partitionKey(turn.partitionKey())
 *         .result("Table for two at 8")
 *         .build());
 * }</pre>
 *
 * @param id the Flow's name, up to 256 bytes
 * @param type the kind of work
 * @param initialState the first step; if your lease ends, the Flow can be claimed in this state
 * @param worker your name, shown as the owner of the lease
 * @param leaseMs how long you hold the Flow, in milliseconds
 * @param payload the input of the work, encoded by the client's codec
 * @param partitionKey the group it belongs to; {@code null} lets the server choose
 * @param parentFlowId a note of the Flow it came from
 * @param rootFlowId a note of the first Flow of the family; its own id when {@code null}
 * @param correlationId an id of your own to find it by
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of this machine; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param priority 0, 1 or 2; it counts when others claim the Flow later
 * @param retentionTtlMs how long to keep the Flow after it has ended, in milliseconds
 * @param maxActiveMs give up on the Flow this long after it was created
 * @param attributes facts to filter and count by
 * @param stateMeta facts about the first state
 * @param values named values stored beside the payload
 * @param valueRefs named values that are stored already, by their references
 */
public record StartAndClaimOptions(
        String id,
        String type,
        String initialState,
        String worker,
        long leaseMs,
        Object payload,
        String partitionKey,
        String parentFlowId,
        String rootFlowId,
        String correlationId,
        long nowMs,
        Long priority,
        Long retentionTtlMs,
        MaxActiveMs maxActiveMs,
        Map<String, ?> attributes,
        Map<String, ?> stateMeta,
        Map<String, ?> values,
        Map<String, String> valueRefs) {
    /**
     * Checks the required fields and copies the maps.
     *
     * @throws IllegalArgumentException if the id, type, state or worker is blank, or the lease is
     *     not positive
     */
    public StartAndClaimOptions {
        requireText(id, "id");
        requireText(type, "type");
        requireText(initialState, "initialState");
        requireText(worker, "worker");
        if (leaseMs <= 0) {
            throw new IllegalArgumentException("leaseMs must be positive");
        }
        attributes = ImmutableCopies.map(attributes);
        stateMeta = ImmutableCopies.map(stateMeta);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
    }

    /**
     * Starts the description of a Flow that you create and hold.
     *
     * <pre>{@code
     * StartAndClaimOptions turn =
     *         StartAndClaimOptions.builder("chat-1-turn-1", "agent", "plan", "agent-7").build();
     * }</pre>
     *
     * @param id the Flow's name, up to 256 bytes
     * @param type the kind of work
     * @param initialState the first step; if your lease ends, others can claim the Flow in this
     *     state
     * @param worker your name, shown as the owner of the lease
     * @return a new builder
     */
    public static Builder builder(String id, String type, String initialState, String worker) {
        return new Builder(id, type, initialState, worker);
    }

    /**
     * Collects the settings for {@link StartAndClaimOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <p>Work that may take five minutes:
     *
     * <pre>{@code
     * StartAndClaimOptions.builder("report-april", "report", "collect", "web-3")
     *         .leaseMs(300_000)
     *         .attribute("month", "april")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String id;
        private final String type;
        private final String initialState;
        private final String worker;
        private long leaseMs = 30_000;
        private Object payload;
        private String partitionKey;
        private String parentFlowId;
        private String rootFlowId;
        private String correlationId;
        private long nowMs;
        private Long priority;
        private Long retentionTtlMs;
        private MaxActiveMs maxActiveMs;
        private final Map<String, Object> attributes = new LinkedHashMap<>();
        private final Map<String, Object> stateMeta = new LinkedHashMap<>();
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();

        private Builder(String id, String type, String initialState, String worker) {
            this.id = id;
            this.type = type;
            this.initialState = initialState;
            this.worker = worker;
        }

        /**
         * How long you hold the Flow before others may take it over. The default is 30,000 (30
         * seconds).
         *
         * @param value milliseconds, more than the first step usually takes
         * @return this builder
         */
        public Builder leaseMs(long value) {
            leaseMs = value;
            return this;
        }

        /**
         * The input of the work, for whoever continues it after a crash.
         *
         * @param value any object your codec can encode; {@code null} for none
         * @return this builder
         */
        public Builder payload(Object value) {
            payload = value;
            return this;
        }

        /**
         * The group the Flow belongs to, such as a customer. Every later command about the Flow
         * needs the same key.
         *
         * @param value the partition key; {@code null} lets the server choose
         * @return this builder
         */
        public Builder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * Notes which Flow this one came from, so {@link FerricStoreClient#byParent(String, String,
         * int)} finds it.
         *
         * @param value the id of the other Flow
         * @return this builder
         */
        public Builder parentFlowId(String value) {
            parentFlowId = value;
            return this;
        }

        /**
         * Notes the first Flow of the family, so {@link FerricStoreClient#byRoot(String, String,
         * int)} finds all of it.
         *
         * @param value the id of the first Flow
         * @return this builder
         */
        public Builder rootFlowId(String value) {
            rootFlowId = value;
            return this;
        }

        /**
         * An id of your own that ties the Flow to a request or a trace.
         *
         * @param value up to 256 bytes
         * @return this builder
         */
        public Builder correlationId(String value) {
            correlationId = value;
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
         * The priority the Flow has if someone else claims it later.
         *
         * @param value 0 (the default), 1 or 2; a higher one is claimed first
         * @return this builder
         */
        public Builder priority(long value) {
            priority = value;
            return this;
        }

        /**
         * How long the Flow can still be read after it has ended.
         *
         * @param value milliseconds; without it the policy of the type counts, otherwise 7 days
         * @return this builder
         */
        public Builder retentionTtlMs(long value) {
            retentionTtlMs = value;
            return this;
        }

        /**
         * Gives up on the Flow if it has not ended this long after it was created.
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
         * Gives up on the Flow after a time, or never.
         *
         * @param value the limit, or {@code null} for the policy of the type
         * @return this builder
         */
        public Builder maxActiveMs(MaxActiveMs value) {
            maxActiveMs = value;
            return this;
        }

        /**
         * Adds one fact to filter, count and query by.
         *
         * @param name up to 64 bytes
         * @param value a text, number or boolean up to 256 bytes, or a list of up to 16 texts
         * @return this builder
         */
        public Builder attribute(String name, Object value) {
            attributes.put(name, value);
            return this;
        }

        /**
         * Adds one fact about the first state, such as {@code model} = {@code small}.
         *
         * @param state the name of the fact, not of a state
         * @param value a text, number or boolean
         * @return this builder
         */
        public Builder stateMeta(String state, Object value) {
            stateMeta.put(state, value);
            return this;
        }

        /**
         * Stores a named value beside the payload.
         *
         * @param name up to 256 bytes
         * @param value any object your codec can encode
         * @return this builder
         */
        public Builder value(String name, Object value) {
            values.put(name, value);
            return this;
        }

        /**
         * Gives the Flow a named value that is stored already, in the same partition.
         *
         * @param name the name in this Flow
         * @param value the {@code ref} that {@link FerricStoreClient#valuePut(Object, String,
         *     String, String, Long)} returned
         * @return this builder
         */
        public Builder valueRef(String name, String value) {
            valueRefs.put(name, value);
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link
         *     FerricStoreClient#startAndClaim(StartAndClaimOptions)}
         * @throws IllegalArgumentException if the id, type, state or worker is blank, or the lease
         *     is not positive
         */
        public StartAndClaimOptions build() {
            return new StartAndClaimOptions(
                    id,
                    type,
                    initialState,
                    worker,
                    leaseMs,
                    payload,
                    partitionKey,
                    parentFlowId,
                    rootFlowId,
                    correlationId,
                    nowMs,
                    priority,
                    retentionTtlMs,
                    maxActiveMs,
                    attributes,
                    stateMeta,
                    values,
                    valueRefs);
        }
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }
}
