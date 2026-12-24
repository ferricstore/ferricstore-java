package com.ferricstore;

/**
 * A Flow with this id exists already in this partition, so no second one was made.
 *
 * <p>Usually that is what you want: an id that says what the work is, such as {@code order-1001},
 * cannot start the same work twice. When the second call is your own retry after a lost answer, set
 * {@link CreateOptions.Builder#idempotent(boolean)}: the same Flow with the same content is then
 * accepted.
 *
 * <pre>{@code
 * try {
 *     client.create(CreateOptions.builder("order-1001", "ship-order").build());
 * } catch (FlowAlreadyExistsException taken) {
 *     FlowRecord stored = client.get("order-1001", null);
 *     System.out.println("already there, in state " + stored.state());
 * }
 * }</pre>
 */
public class FlowAlreadyExistsException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this when the server refuses the id.
     *
     * @param message what the server said
     * @param cause the server's answer
     */
    public FlowAlreadyExistsException(String message, Throwable cause) {
        super(message, cause);
    }
}
