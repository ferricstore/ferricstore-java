package com.ferricstore;

/**
 * There is no Flow with this id in this partition.
 *
 * <p>Most often the partition key is missing or another one than the Flow was created with. The
 * Flow may also have been removed: a finished Flow is kept only as long as its retention says.
 * Reading with {@link FerricStoreClient#get(String, String)} gives {@code null} instead of this
 * exception.
 *
 * <pre>{@code
 * try {
 *     client.signal("order-1001", SignalOptions.builder("paid").partitionKey("customer-7").build());
 * } catch (FlowNotFoundException gone) {
 *     System.out.println("this order was never started, or is already cleaned up");
 * }
 * }</pre>
 */
public class FlowNotFoundException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK does this when the server does not know the Flow.
     *
     * @param message what the server said
     * @param cause the server's answer
     */
    public FlowNotFoundException(String message, Throwable cause) {
        super(message, cause);
    }
}
