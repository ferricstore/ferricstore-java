package com.ferricstore;

/**
 * Something went wrong while talking to the server. Every exception of this SDK extends it, so one
 * {@code catch} covers them all.
 *
 * <p>Catch a subclass when you can do something about it, for example {@link StaleLeaseException}
 * or {@link OverloadedException}, and this class for the rest. A wrong argument that the SDK sees
 * by itself is an {@link IllegalArgumentException} instead.
 *
 * <p>Try again when the server is busy, give up on anything else:
 *
 * <pre>{@code
 * CreateOptions order = CreateOptions.builder("order-1001", "ship-order").build();
 * try {
 *     client.create(order);
 * } catch (OverloadedException busy) {
 *     LockSupport.parkNanos(Duration.ofSeconds(1).toNanos());
 *     client.create(order);
 * } catch (FerricStoreException failure) {
 *     System.err.println("order-1001 is not saved: " + failure.getMessage());
 * }
 * }</pre>
 *
 * @see RequestDeliveryFailure
 */
public class FerricStoreException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    /** The Flow whose claim the refused command showed to be lost. */
    @SuppressWarnings("PMD.AvoidUsingVolatile")
    private transient volatile String lostClaim;

    /**
     * Makes an exception with a message, for example in a {@link CommandExecutor} of your own.
     *
     * @param message what went wrong
     */
    public FerricStoreException(String message) {
        super(message);
    }

    /**
     * Makes an exception that wraps another failure.
     *
     * @param message what went wrong
     * @param cause the failure behind it
     */
    public FerricStoreException(String message, Throwable cause) {
        super(message, cause);
    }

    /** Notes that a step's own command failed with this: the claim on {@code flow} is gone. */
    void loses(String flow) {
        lostClaim = flow;
    }

    /** Whether this says that the claim on {@code flow} is gone, not something about another. */
    boolean lost(String flow) {
        return flow.equals(lostClaim);
    }
}
