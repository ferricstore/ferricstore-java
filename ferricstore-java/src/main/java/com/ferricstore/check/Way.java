package com.ferricstore.check;

/**
 * How a handler comes to a line, besides the state its Flow is in.
 *
 * @param isInLoop whether it may run many times
 * @param isOnce whether it runs only when a key that was saved before is new
 * @param hasNote whether the server keeps a note of it: an effect
 */
record Way(boolean isInLoop, boolean isOnce, boolean hasNote) {
    static final Way STRAIGHT = new Way(false, false, false);
}
