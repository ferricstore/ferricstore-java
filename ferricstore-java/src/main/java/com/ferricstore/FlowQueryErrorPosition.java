package com.ferricstore;

import java.io.Serializable;

/**
 * Where in an FQL1 query the server found a mistake, as a {@link FlowQueryException} reports it.
 * All three count from 1.
 *
 * @param byteOffset 1-based UTF-8 byte in the query (wire field {@code byte})
 * @param line 1-based line in the query
 * @param column 1-based column in the line, in characters
 */
public record FlowQueryErrorPosition(int byteOffset, int line, int column) implements Serializable {
    private static final long serialVersionUID = 1L;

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
