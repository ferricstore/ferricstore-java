package com.ferricstore;

/**
 * Rules for one state of a type: in which order its Flows run, and how they are tried again.
 *
 * <p>A {@code fifo} state is for work that must stay in order, such as the messages of one
 * conversation. Put what belongs together into one partition: order is kept inside a partition, and
 * different partitions run side by side. Flows in a {@code fifo} state need a partition key and
 * cannot have a priority.
 *
 * <pre>{@code
 * client.installPolicy("chat-message",
 *         FlowPolicyOptions.builder().statePolicy("queued", FlowStatePolicy.fifo()).build());
 * client.create(CreateOptions.builder("message-1", "chat-message")
 *         .partitionKey("conversation-7")
 *         .payload("hi")
 *         .build());
 * }</pre>
 *
 * @param mode side by side or one after the other; {@code null} leaves it as it is
 * @param retry how to try again in this state; {@code null} leaves it as it is
 */
public record FlowStatePolicy(FlowStateMode mode, RetryPolicy retry) {
    /**
     * One Flow at a time in each partition, the oldest first.
     *
     * <pre>{@code
     * FlowPolicyOptions.builder().statePolicy("queued", FlowStatePolicy.fifo()).build();
     * }</pre>
     *
     * @return the rules, with the type's own way to try again
     */
    public static FlowStatePolicy fifo() {
        return fifo(null);
    }

    /**
     * One Flow at a time in each partition, with its own way to try again. Keep the waits short:
     * while one Flow waits for its next try, those behind it wait too.
     *
     * <pre>{@code
     * FlowStatePolicy.fifo(new RetryPolicy(2, "fixed", 500L, 500L, 0, "failed"));
     * }</pre>
     *
     * @param retry how to try again
     * @return the rules
     */
    public static FlowStatePolicy fifo(RetryPolicy retry) {
        return new FlowStatePolicy(FlowStateMode.FIFO, retry);
    }

    /**
     * As many Flows at once as there are workers. Use it to turn a {@code fifo} state back.
     *
     * <pre>{@code
     * FlowPolicyOptions.builder().statePolicy("queued", FlowStatePolicy.parallel()).build();
     * }</pre>
     *
     * @return the rules, with the type's own way to try again
     */
    public static FlowStatePolicy parallel() {
        return parallel(null);
    }

    /**
     * As many Flows at once as there are workers, with this state's own way to try again.
     *
     * <p>The step that calls a slow partner is tried longer than the others:
     *
     * <pre>{@code
     * FlowPolicyOptions.builder()
     *         .statePolicy("ask-partner", FlowStatePolicy.parallel(
     *                 new RetryPolicy(10, "exponential", 5_000L, 600_000L, 20, "failed")))
     *         .build();
     * }</pre>
     *
     * @param retry how to try again
     * @return the rules
     */
    public static FlowStatePolicy parallel(RetryPolicy retry) {
        return new FlowStatePolicy(FlowStateMode.PARALLEL, retry);
    }
}
