package com.ferricstore;

/**
 * Thrown before anything is sent when a claim prefers partitions and the native server cannot.
 * {@code ferricstore2} 0.2.12 or newer can. Over HTTP the server refuses the claim itself.
 */
public final class ClaimPreferenceUnsupportedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    public ClaimPreferenceUnsupportedException(String message) {
        super(message);
    }
}
