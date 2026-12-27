package com.ferricstore.check;

/**
 * What one SQL statement does, and to which table.
 *
 * @param change {@code stock = stock - 1}, when it changes a value by an amount, or {@code null}
 * @param keepsOneRow whether a second time adds no second row
 * @param savesAKey whether it also tells that the row was new
 */
record Statement(
        String verb, String table, String change, boolean keepsOneRow, boolean savesAKey) {}
