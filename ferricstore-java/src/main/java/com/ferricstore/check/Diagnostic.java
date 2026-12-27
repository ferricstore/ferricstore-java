package com.ferricstore.check;

/**
 * One thing that is wrong or doubtful.
 *
 * @param state the state it is about; {@code null} for a comment
 */
record Diagnostic(
        String code,
        Severity severity,
        String file,
        int line,
        String workflow,
        String state,
        Said said) {}
