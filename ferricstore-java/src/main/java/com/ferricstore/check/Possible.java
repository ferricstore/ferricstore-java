package com.ferricstore.check;

import java.util.List;
import java.util.stream.Stream;

/**
 * What an expression may stand for.
 *
 * @param values every value that is known
 * @param sure {@code false} when only some of them count, as for a variable that is set in several
 *     places
 * @param open {@code true} when there may be others
 */
record Possible(List<Value> values, boolean sure, boolean open) {
    /** Names of values that lead to too many places are not followed to their end. */
    static final int MAX_VALUES = 200;

    static final Possible NOTHING = new Possible(List.of(), true, false);
    static final Possible UNKNOWN = new Possible(List.of(), true, true);

    static Possible only(Value value) {
        return new Possible(List.of(value), true, false);
    }

    /** Both together. */
    Possible and(Possible other) {
        if (values.size() + other.values.size() > MAX_VALUES) {
            return UNKNOWN;
        }
        return new Possible(
                Stream.concat(values.stream(), other.values.stream()).toList(),
                sure && other.sure,
                open || other.open);
    }

    /** The same values, when only one of them counts. */
    Possible either() {
        return new Possible(values, sure && values.size() == 1, open);
    }

    boolean isEmpty() {
        return values.isEmpty() && !open;
    }
}
