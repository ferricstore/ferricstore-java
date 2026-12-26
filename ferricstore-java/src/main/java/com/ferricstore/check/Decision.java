package com.ferricstore.check;

import com.sun.source.tree.Tree;
import java.util.Map;

/**
 * What some code decides about a Flow, or what it returns in place of a decision.
 *
 * @param kind what it is
 * @param node the code that makes it
 * @param targets where the Flow goes, and for a parent where it waits. {@code null} when that
 *     cannot be read
 * @param waits whether the Flow is not due at once
 * @param isWritten for {@code null}: whether it stands in the {@code return} itself
 * @param after where a parent goes after its children, by how they ended. Without a value for a
 *     state that cannot be read
 */
record Decision(
        Kind kind,
        Tree node,
        Names targets,
        boolean waits,
        boolean isWritten,
        Map<String, Names> after) {
    /** What a handler can return. */
    enum Kind {
        TRANSITION("transition"),
        CHILDREN("children"),
        COMPLETED("completed"),
        FAILED("failed"),
        RETRY("retry"),
        RELEASE("release"),
        /** It is {@code null}. */
        NOTHING("nothing"),
        /** Nobody can tell what it is. */
        UNREAD("unread");

        private final String text;

        Kind(String text) {
            this.text = text;
        }

        String text() {
            return text;
        }
    }

    static Decision of(Kind kind, Tree node) {
        return new Decision(kind, node, null, false, false, Map.of());
    }

    static Decision nothing(Tree node, boolean isWritten) {
        return new Decision(Kind.NOTHING, node, null, false, isWritten, Map.of());
    }

    static Decision transition(Tree node, Names targets, boolean waits) {
        return new Decision(Kind.TRANSITION, node, targets, waits, false, Map.of());
    }

    static Decision children(Tree node, Names waiting, Map<String, Names> after) {
        return new Decision(Kind.CHILDREN, node, waiting, false, false, after);
    }

    boolean isNothing() {
        return kind == Kind.NOTHING;
    }

    /** Whether a method of this library made it. */
    boolean isMade() {
        return kind != Kind.NOTHING && kind != Kind.UNREAD;
    }
}
