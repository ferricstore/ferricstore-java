package com.ferricstore;

/**
 * Which events of a Flow's history to read. See {@link FerricStoreClient#history(String,
 * HistoryOptions)}.
 *
 * <p>Why did this order take so long? Look at its failed tries, with their errors:
 *
 * <pre>{@code
 * List<Object> tries = client.history("order-1001", HistoryOptions.builder()
 *         .partitionKey("customer-7")
 *         .event("retry")
 *         .values(true)
 *         .build());
 * }</pre>
 *
 * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
 *     without one
 * @param count how many events at most: the newest ones, 100 unless set
 * @param fromEvent not before this event id, itself included
 * @param toEvent not after this event id, itself included
 * @param fromMs not before this time, in milliseconds since 1970
 * @param toMs not after this time, in milliseconds since 1970
 * @param fromVersion not before this version of the Flow
 * @param toVersion not after this version of the Flow
 * @param reverse {@code true} for the newest first
 * @param event only events of this kind, such as {@code claimed}
 * @param worker only events of this worker
 * @param includeCold whether FerricStore (Elixir) also reads events it has moved to disk
 * @param consistentProjection whether FerricStore (Elixir) first waits until all events are
 *     readable
 * @param values {@code true} to bring the payload, result and error of each event
 * @param payloadMaxBytes leave out those larger than this
 */
public record HistoryOptions(
        String partitionKey,
        int count,
        String fromEvent,
        String toEvent,
        Long fromMs,
        Long toMs,
        Long fromVersion,
        Long toVersion,
        Boolean reverse,
        String event,
        String worker,
        Boolean includeCold,
        Boolean consistentProjection,
        Boolean values,
        Long payloadMaxBytes) {
    /**
     * Checks the numbers.
     *
     * @throws IllegalArgumentException if {@code count} is not positive, or another number is
     *     negative
     */
    public HistoryOptions {
        FlowValidation.requirePositive(count, "history count");
        FlowValidation.requireOptionalNonNegative(fromMs, "history fromMs");
        FlowValidation.requireOptionalNonNegative(toMs, "history toMs");
        FlowValidation.requireOptionalNonNegative(fromVersion, "history fromVersion");
        FlowValidation.requireOptionalNonNegative(toVersion, "history toVersion");
        FlowValidation.requireOptionalNonNegative(payloadMaxBytes, "history payloadMaxBytes");
    }

    /**
     * Starts the description of a read.
     *
     * <pre>{@code
     * HistoryOptions.builder().count(20).reverse(true).build();
     * }</pre>
     *
     * @return a new builder for the newest 100 events
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects the settings for {@link HistoryOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <p>What one worker did in the last hour:
     *
     * <pre>{@code
     * HistoryOptions.builder()
     *         .worker("packer-1")
     *         .fromMs(System.currentTimeMillis() - Duration.ofHours(1).toMillis())
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private String partitionKey;
        private int count = 100;
        private String fromEvent;
        private String toEvent;
        private Long fromMs;
        private Long toMs;
        private Long fromVersion;
        private Long toVersion;
        private Boolean reverse;
        private String event;
        private String worker;
        private Boolean includeCold;
        private Boolean consistentProjection;
        private Boolean values;
        private Long payloadMaxBytes;

        /** Starts with nothing set; {@link HistoryOptions#builder()} does the same. */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Builder() {}

        /**
         * The partition the Flow was created with. With a wrong or missing one the history is
         * empty.
         *
         * @param value the partition key; {@code null} for a Flow created without one
         * @return this builder
         */
        public Builder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * How many events at most. When there are more, you get the newest ones, still in the order
         * they happened.
         *
         * @param value 1 to 10,000; the default is 100
         * @return this builder
         */
        public Builder count(int value) {
            count = value;
            return this;
        }

        /**
         * Starts at an event you know, itself included.
         *
         * @param value an event id, such as {@code 1700000000000-3}
         * @return this builder
         */
        public Builder fromEvent(String value) {
            fromEvent = value;
            return this;
        }

        /**
         * Stops at an event you know, itself included.
         *
         * @param value an event id, such as {@code 1700000000000-7}
         * @return this builder
         */
        public Builder toEvent(String value) {
            toEvent = value;
            return this;
        }

        /**
         * Leaves out what happened before a time.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public Builder fromMs(long value) {
            fromMs = value;
            return this;
        }

        /**
         * Leaves out what happened after a time.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public Builder toMs(long value) {
            toMs = value;
            return this;
        }

        /**
         * Leaves out what happened before a version of the Flow. Use it to read only what is new
         * since your last look.
         *
         * @param value a version, from {@link FlowRecord#version()}
         * @return this builder
         */
        public Builder fromVersion(long value) {
            fromVersion = value;
            return this;
        }

        /**
         * Leaves out what happened after a version of the Flow.
         *
         * @param value a version, from {@link FlowRecord#version()}
         * @return this builder
         */
        public Builder toVersion(long value) {
            toVersion = value;
            return this;
        }

        /**
         * Turns the order round: the newest event first.
         *
         * @param value {@code true} for the newest first; the default is {@code false}
         * @return this builder
         */
        public Builder reverse(boolean value) {
            reverse = value;
            return this;
        }

        /**
         * Reads only one kind of event.
         *
         * @param value for example {@code created}, {@code claimed}, {@code transitioned}, {@code
         *     retry}, {@code signaled}, {@code completed} or {@code failed}
         * @return this builder
         */
        public Builder event(String value) {
            event = value;
            return this;
        }

        /**
         * Reads only what one worker did.
         *
         * @param value the worker's name, as in its claims
         * @return this builder
         */
        public Builder worker(String value) {
            worker = value;
            return this;
        }

        /**
         * Whether FerricStore (Elixir) also reads older events that it has moved to disk.
         * ferricstore2 always reads all events.
         *
         * @param value {@code true} to include them
         * @return this builder
         */
        public Builder includeCold(boolean value) {
            includeCold = value;
            return this;
        }

        /**
         * Whether FerricStore (Elixir) first waits until every event so far can be read. Slower,
         * but nothing that has just happened is missing. It makes no difference on ferricstore2.
         *
         * @param value {@code true} to wait
         * @return this builder
         */
        public Builder consistentProjection(boolean value) {
            consistentProjection = value;
            return this;
        }

        /**
         * Brings the payload, result and error of each event along, for example to see why each try
         * failed.
         *
         * @param value {@code true} to bring them; the default is {@code false}
         * @return this builder
         */
        public Builder values(boolean value) {
            values = value;
            return this;
        }

        /**
         * With {@link #values(boolean)}: leaves out contents larger than this.
         *
         * @param value a number of bytes; 65,536 is the default and the most
         * @return this builder
         */
        public Builder payloadMaxBytes(long value) {
            payloadMaxBytes = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#history(String, HistoryOptions)}
         * @throws IllegalArgumentException if {@code count} is not positive, or another number is
         *     negative
         */
        public HistoryOptions build() {
            return new HistoryOptions(
                    partitionKey,
                    count,
                    fromEvent,
                    toEvent,
                    fromMs,
                    toMs,
                    fromVersion,
                    toVersion,
                    reverse,
                    event,
                    worker,
                    includeCold,
                    consistentProjection,
                    values,
                    payloadMaxBytes);
        }
    }
}
