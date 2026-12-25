package com.ferricstore;

/**
 * A failure that knows whether the command may have been carried out.
 *
 * <p>The exceptions of the transports have this: {@link NativeServerException}, {@link
 * NativeProtocolException}, {@link HttpCommandException}, {@link HttpTransportException}, {@link
 * OverloadedException}, {@link InvalidCommandException} and {@link FlowQueryException}. Other
 * exceptions may have one of these as their cause.
 *
 * <pre>{@code
 * try {
 *     client.command("PING");
 * } catch (FerricStoreException failure) {
 *     if (failure instanceof RequestDeliveryFailure known
 *             && known.delivery() == RequestDelivery.NOT_SENT) {
 *         System.out.println("safe to send again");
 *     }
 * }
 * }</pre>
 */
@FunctionalInterface
public interface RequestDeliveryFailure {
    /**
     * How far the command came before it failed.
     *
     * <pre>{@code
     * static boolean safeToSendAgain(FerricStoreException failure) {
     *     return failure instanceof RequestDeliveryFailure known
     *             && known.delivery() == RequestDelivery.NOT_SENT;
     * }
     * }</pre>
     *
     * @return whether the command was not sent, was refused, or may have been carried out
     */
    RequestDelivery delivery();
}
