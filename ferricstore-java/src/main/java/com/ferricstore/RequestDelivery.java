package com.ferricstore;

/**
 * Says how far a failed command came, so you know whether you may send it again.
 *
 * <p>Ask a failure for it with {@link RequestDeliveryFailure#delivery()}. After {@link #UNKNOWN},
 * first look at what is stored, or send the command again only when doing it twice does no harm.
 *
 * <p>Send a payment request again only when it cannot have been carried out:
 *
 * <pre>{@code
 * try {
 *     client.create(CreateOptions.builder("payment-88", "charge-card").build());
 * } catch (FerricStoreException failure) {
 *     boolean mayHaveHappened = !(failure instanceof RequestDeliveryFailure known)
 *             || known.delivery() == RequestDelivery.UNKNOWN;
 *     if (mayHaveHappened && client.get("payment-88", null) != null) {
 *         return;
 *     }
 *     throw failure;
 * }
 * }</pre>
 */
public enum RequestDelivery {
    /**
     * The command never left your program. Nothing changed on the server, and sending it again is
     * safe.
     */
    NOT_SENT,
    /**
     * The server got the command and refused it. Nothing changed; the same command will be refused
     * again until you change it, or until the server is less busy.
     */
    REJECTED,
    /**
     * The connection broke or the time ran out before the answer came. The change may have been
     * made.
     */
    UNKNOWN
}
