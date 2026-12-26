package com.ferricstore.check;

import com.sun.source.tree.Tree;

/**
 * An expression together with the parameters that it sees.
 *
 * @param tree the expression; {@code null} when nobody can tell. The class itself stands for a
 *     {@code this} that nobody knows more about
 * @param scope what the parameters around it were given
 * @param entry the entry of a {@code Map}, when it is one that is not written out by itself
 */
record Value(Tree tree, Scope scope, Row entry) {
    static final Value UNKNOWN = new Value(null, null, null);

    static Value of(Tree tree, Scope scope) {
        return new Value(tree, scope, null);
    }

    static Value of(Row entry) {
        return new Value(null, null, entry);
    }

    /** Another expression at the same place. */
    Value with(Tree other) {
        return new Value(other, scope, null);
    }

    boolean isUnknown() {
        return tree == null && entry == null;
    }
}
