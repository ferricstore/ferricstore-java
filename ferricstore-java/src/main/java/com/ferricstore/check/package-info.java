/**
 * A checker for workflow code: it finds a state without a handler, a Flow that never ends, and work
 * that a second run would do twice, before anything runs.
 *
 * <p>Start with {@link com.ferricstore.check.Main}. Workers and clients do not use this package,
 * and it does not change what they do.
 */
package com.ferricstore.check;
