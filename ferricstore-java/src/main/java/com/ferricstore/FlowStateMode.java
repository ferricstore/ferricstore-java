package com.ferricstore;

/**
 * Whether the Flows in a state run side by side or one after the other. See {@link
 * FlowStatePolicy}.
 *
 * <p>One message of a conversation at a time, in the order they came:
 *
 * <pre>{@code
 * client.installPolicy("chat-message", FlowPolicyOptions.builder()
 *         .statePolicy("queued", new FlowStatePolicy(FlowStateMode.FIFO, null))
 *         .build());
 * }</pre>
 */
public enum FlowStateMode {
    /**
     * Any Flow that is due can be claimed, as many at once as there are workers. This is the
     * default.
     */
    PARALLEL,
    /**
     * In each partition only one Flow runs, the oldest first. The next waits until the one before
     * has left the state, its retries included.
     */
    FIFO
}
