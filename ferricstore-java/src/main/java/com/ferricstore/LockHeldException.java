package com.ferricstore;

/**
 * Another owner has the lock, so you did not get it.
 *
 * <p>Try again later or skip the work; the lock ends by itself when its time is up.
 *
 * <pre>{@code
 * try {
 *     client.lock("import:prices", "server-3", 60_000);
 * } catch (LockHeldException someoneElse) {
 *     System.out.println("another server imports the prices already");
 * }
 * }</pre>
 */
public class LockHeldException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this when the server refuses the lock.
     *
     * @param message what the server said
     * @param cause the server's answer
     */
    public LockHeldException(String message, Throwable cause) {
        super(message, cause);
    }
}
