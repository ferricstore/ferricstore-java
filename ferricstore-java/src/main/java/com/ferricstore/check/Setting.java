package com.ferricstore.check;

import java.util.List;

/**
 * What some options say about one of their settings.
 *
 * @param values what it is set to
 * @param open {@code true} when it may be set by something that cannot be read
 */
record Setting(List<Value> values, boolean open) {
    boolean isEmpty() {
        return values.isEmpty() && !open;
    }
}
