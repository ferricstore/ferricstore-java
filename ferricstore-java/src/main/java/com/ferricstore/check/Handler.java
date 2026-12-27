package com.ferricstore.check;

/**
 * What a workflow does in one state.
 *
 * @param run the function; {@code null} when it cannot be read
 * @param place where it is given to the workflow
 * @param isAsync whether it is one that gives a {@code CompletionStage}
 */
record Handler(Function run, Place place, boolean isAsync) {}
