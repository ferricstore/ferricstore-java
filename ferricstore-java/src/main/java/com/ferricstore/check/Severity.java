package com.ferricstore.check;

import java.util.Locale;

/** How bad a problem is. Only an error changes the exit code. */
enum Severity {
    ERROR,
    WARNING,
    RECOMMENDATION;

    static Severity of(boolean isSure) {
        return isSure ? ERROR : WARNING;
    }

    String text() {
        return name().toLowerCase(Locale.ROOT);
    }
}
