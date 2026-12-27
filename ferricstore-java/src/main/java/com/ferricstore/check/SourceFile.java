package com.ferricstore.check;

import com.sun.source.tree.CompilationUnitTree;
import java.util.Map;

/**
 * One file of the project.
 *
 * @param label how messages name it
 * @param unit what the compiler read in it
 * @param text what is written in it
 * @param comments the comments for the checker, by their line
 */
record SourceFile(
        String label, CompilationUnitTree unit, String text, Map<Integer, String> comments) {
    int line(long position) {
        return (int) unit.getLineMap().getLineNumber(position);
    }
}
