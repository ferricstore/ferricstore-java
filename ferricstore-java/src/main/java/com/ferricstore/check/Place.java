package com.ferricstore.check;

import com.sun.source.tree.Tree;
import java.util.Comparator;

/**
 * A piece of code that a message points to.
 *
 * @param file where it is
 * @param node the code
 * @param at where the line of the message is. In a chain of calls that is the name of the method,
 *     and not the begin of the chain
 * @param last the last position whose line may hold a comment about it
 */
record Place(SourceFile file, Tree node, long at, long last) {
    /** First by the file, and then by the line in it. */
    static final Comparator<Place> IN_ORDER =
            Comparator.comparing((Place each) -> each.file.label()).thenComparingLong(Place::at);

    int line() {
        return file.line(at);
    }
}
