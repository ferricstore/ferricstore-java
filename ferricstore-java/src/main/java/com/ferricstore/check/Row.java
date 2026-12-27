package com.ferricstore.check;

/**
 * One entry of a table that is written out in the code.
 *
 * @param key the key in a {@code Map}, and {@code null} in a list
 * @param value what the table has there
 */
record Row(Value key, Value value) {}
