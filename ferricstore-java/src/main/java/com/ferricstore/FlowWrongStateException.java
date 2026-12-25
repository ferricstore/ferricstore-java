package com.ferricstore;

/**
 * The Flow is in another state than the one your command expected, so nothing was changed.
 *
 * <p>Somebody moved the Flow before you did. Read it again and decide from its present state.
 *
 * <pre>{@code
 * try {
 *     client.signal("order-1001",
 *             SignalOptions.builder("paid").ifState("waiting-for-payment").build());
 * } catch (FlowWrongStateException moved) {
 *     System.out.println("now in state " + client.get("order-1001", null).state());
 * }
 * }</pre>
 */
public class FlowWrongStateException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this when the server refuses a change because of the state.
     *
     * @param message what the server said
     * @param cause the server's answer
     */
    public FlowWrongStateException(String message, Throwable cause) {
        super(message, cause);
    }
}
