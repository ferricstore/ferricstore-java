package com.ferricstore;

/**
 * You tried to release or extend a lock that you do not have, often because its time was up.
 *
 * <p>Another program may be doing the protected work now, so stop yours.
 *
 * <pre>{@code
 * try {
 *     client.extendLock("import:prices", "server-3", 60_000);
 * } catch (LockNotOwnedException lost) {
 *     System.out.println("stop: the import may be running somewhere else");
 * }
 * }</pre>
 */
public class LockNotOwnedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this when the server says the lock is not yours.
     *
     * @param message what the server said
     * @param cause the server's answer
     */
    public LockNotOwnedException(String message, Throwable cause) {
        super(message, cause);
    }
}
