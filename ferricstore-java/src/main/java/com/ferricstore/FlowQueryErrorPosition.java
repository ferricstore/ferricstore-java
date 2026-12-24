package com.ferricstore;

import java.io.Serializable;

/**
 * The place in an FQL1 query where the server found a mistake. All three numbers start at 1.
 *
 * <p>Point at the mistake in the query text:
 *
 * <pre>{@code
 * String query = "FROM runs WHERE state = 'failed' RETURN RECORDS";
 * try {
 *     client.flowQuery(query, Map.of());
 * } catch (FlowQueryException mistake) {
 *     if (mistake.position() != null) {
 *         System.err.println(query);
 *         System.err.println(" ".repeat(mistake.position().column() - 1) + "^");
 *     }
 * }
 * }</pre>
 *
 * @param byteOffset the byte in the UTF-8 text of the query
 * @param line the line of the query
 * @param column the character in that line
 * @see FlowQueryException#position()
 */
public record FlowQueryErrorPosition(int byteOffset, int line, int column) implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * Checks that all three numbers are at least 1.
     *
     * @throws IllegalArgumentException if one of them is smaller
     */
    public FlowQueryErrorPosition {
        if (byteOffset < 1) {
            throw new IllegalArgumentException("byteOffset must be positive");
        }
        if (line < 1) {
            throw new IllegalArgumentException("line must be positive");
        }
        if (column < 1) {
            throw new IllegalArgumentException("column must be positive");
        }
    }
}
