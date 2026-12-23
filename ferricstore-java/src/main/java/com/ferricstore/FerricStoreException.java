package com.ferricstore;

public class FerricStoreException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    /** The Flow whose claim the refused command showed to be lost. */
    @SuppressWarnings("PMD.AvoidUsingVolatile")
    private transient volatile String lostClaim;

    public FerricStoreException(String message) {
        super(message);
    }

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
