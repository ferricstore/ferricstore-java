package com.ferricstore;

/**
 * The command itself is wrong: an unknown option, a missing argument or a value that is not
 * allowed. Sending it again does not help.
 *
 * <p>With the typed methods of this SDK it often means that the server is older than the feature
 * you use.
 *
 * <pre>{@code
 * try {
 *     client.command("SET", "stock:pen");
 * } catch (InvalidCommandException wrong) {
 *     System.err.println("fix the command: " + wrong.getMessage());
 * }
 * }</pre>
 */
public class InvalidCommandException extends FerricStoreException
        implements RequestDeliveryFailure {
    private static final long serialVersionUID = 1L;

    /** Whether the command was sent before it was found to be wrong. */
    private final RequestDelivery delivery;

    /**
     * Makes the exception for a command that was found to be wrong before it was sent.
     *
     * @param message what is wrong
     */
    public InvalidCommandException(String message) {
        super(message);
        delivery = RequestDelivery.NOT_SENT;
    }

    /**
     * Makes the exception for a command that the server refused.
     *
     * @param message what the server said
     * @param cause the server's answer
     */
    public InvalidCommandException(String message, Throwable cause) {
        super(message, cause);
        delivery = RequestDelivery.REJECTED;
    }

    @Override
    public RequestDelivery delivery() {
        return delivery;
    }
}
