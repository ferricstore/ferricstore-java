package com.ferricstore;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Tells a Flow that something happened outside, and says what the Flow does then. See {@link
 * FerricStoreClient#signal(String, SignalOptions)}.
 *
 * <p>The payment provider calls back, maybe twice, so its own event id is the key:
 *
 * <pre>{@code
 * client.signal("order-1001", SignalOptions.builder("paid")
 *         .partitionKey("customer-7")
 *         .ifState("waiting-for-payment")
 *         .transitionTo("paid")
 *         .idempotencyKey("evt_81")
 *         .value("receipt", "R-556")
 *         .build());
 * }</pre>
 *
 * @param signal what happened, a name of your own
 * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
 *     without one
 * @param idempotencyKey the event's own id; a second signal with it changes nothing
 * @param ifStates only if the Flow is in one of these states; empty for any
 * @param transitionTo the state the Flow goes to; {@code null} leaves it where it is
 * @param runAtMs with a move: not to be claimed before this time, in milliseconds since 1970
 * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it was
 *     started with {@code --client-clock true}); {@code null} means the clock
 * @param values named values to store with the Flow in the same step
 * @param valueRefs named values to store by reference in the same step
 * @param dropValues named values to remove
 * @param overrideValues named values that may be replaced
 */
public record SignalOptions(
        String signal,
        String partitionKey,
        String idempotencyKey,
        List<String> ifStates,
        String transitionTo,
        Long runAtMs,
        Long nowMs,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        List<String> dropValues,
        List<String> overrideValues) {
    /**
     * Checks the name and copies the collections.
     *
     * @throws IllegalArgumentException if the name of the signal is blank
     */
    public SignalOptions {
        FlowValidation.requireText(signal, "signal");
        ifStates = ImmutableCopies.list(ifStates);
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
        dropValues = ImmutableCopies.list(dropValues);
        overrideValues = ImmutableCopies.list(overrideValues);
    }

    /**
     * Starts the description of a signal.
     *
     * <pre>{@code
     * SignalOptions.builder("customer-wrote").value("last-message", "any news?").build();
     * }</pre>
     *
     * @param signal what happened, a name of your own; it shows in the history
     * @return a new builder
     */
    public static Builder builder(String signal) {
        return new Builder(signal);
    }

    /**
     * Collects the settings for {@link SignalOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * SignalOptions.builder("approved")
     *         .ifState("waiting-for-approval")
     *         .transitionTo("approved")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String signal;
        private String partitionKey;
        private String idempotencyKey;
        private final List<String> ifStates = new ArrayList<>();
        private String transitionTo;
        private Long runAtMs;
        private Long nowMs;
        private final Map<String, Object> values = new LinkedHashMap<>();
        private final Map<String, String> valueRefs = new LinkedHashMap<>();
        private final List<String> dropValues = new ArrayList<>();
        private final List<String> overrideValues = new ArrayList<>();

        private Builder(String signal) {
            this.signal = signal;
        }

        /**
         * The partition the Flow was created with. With a wrong or missing one the Flow is not
         * found.
         *
         * @param value the partition key; {@code null} for a Flow created without one
         * @return this builder
         */
        public Builder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * The event's own id. If the same event arrives twice, the second signal changes nothing
         * and answers like the first. FerricStore looks at {@link #ifState(String)} first: when the
         * first signal moved the Flow on, the second throws a {@link FlowWrongStateException}.
         *
         * @param value an id that is different for every event. The same id with other content is
         *     refused
         * @return this builder
         */
        public Builder idempotencyKey(String value) {
            idempotencyKey = value;
            return this;
        }

        /**
         * Accepts the signal only while the Flow is in this state. Call it again to add more
         * states. {@link #transitionTo(String)} needs at least one.
         *
         * @param value a state in which the signal makes sense
         * @return this builder
         */
        public Builder ifState(String value) {
            ifStates.add(value);
            return this;
        }

        /**
         * Accepts the signal only while the Flow is in one of these states.
         *
         * @param values the states
         * @return this builder
         */
        public Builder ifStates(List<String> values) {
            ifStates.addAll(values);
            return this;
        }

        /**
         * Moves the Flow on, so a worker can claim it. Without this the signal only leaves its mark
         * in the history, and its values.
         *
         * @param value the next state; it needs {@link #ifState(String)}
         * @return this builder
         */
        public Builder transitionTo(String value) {
            transitionTo = value;
            return this;
        }

        /**
         * Holds the Flow back in its new state until a time.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public Builder runAtMs(long value) {
            runAtMs = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public Builder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Leaves a named value with the Flow, such as the receipt that came with the payment.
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
         * Leaves a named value that is stored already, in the Flow's partition.
         *
         * @param name the name in this Flow
         * @param value the reference
         * @return this builder
         */
        public Builder valueRef(String name, String value) {
            valueRefs.put(name, value);
            return this;
        }

        /**
         * Removes one named value of the Flow.
         *
         * @param value the name
         * @return this builder
         */
        public Builder dropValue(String value) {
            dropValues.add(value);
            return this;
        }

        /**
         * Allows one named value to be replaced by {@link #value(String, Object)}. Without this a
         * name that is taken keeps its value and the signal is refused.
         *
         * @param value the name
         * @return this builder
         */
        public Builder overrideValue(String value) {
            overrideValues.add(value);
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#signal(String, SignalOptions)}
         * @throws IllegalArgumentException if the name of the signal is blank
         */
        public SignalOptions build() {
            return new SignalOptions(
                    signal,
                    partitionKey,
                    idempotencyKey,
                    ifStates,
                    transitionTo,
                    runAtMs,
                    nowMs,
                    values,
                    valueRefs,
                    dropValues,
                    overrideValues);
        }
    }
}
