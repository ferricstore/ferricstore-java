package com.ferricstore.check;

/**
 * A call that does something each time it is made.
 *
 * @param takes how to give it a key, with {@code KEY} in its place; {@code null} when it takes none
 * @param isPerhaps whether only some of those that get the key look at it
 * @param again what a second call does
 */
record Service(String takes, boolean isPerhaps, String again) {}
