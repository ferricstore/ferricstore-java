package com.ferricstore.check;

/** Something that was asked for cannot be read, so nothing can be said about it. */
final class UnreadableException extends Exception {
    private static final long serialVersionUID = 1L;

    UnreadableException(String message) {
        super(message);
    }
}
