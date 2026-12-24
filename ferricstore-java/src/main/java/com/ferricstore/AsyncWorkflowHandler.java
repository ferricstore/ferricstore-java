package com.ferricstore;

import java.util.concurrent.CompletionStage;

/**
 * Your code for one state of a workflow, when it ends later: it calls other systems without
 * blocking a thread. Register it with {@link Workflow#stateAsync(String, AsyncWorkflowHandler)}.
 *
 * <pre>{@code
 * AsyncWorkflowHandler buyLabel = ctx -> CompletableFuture
 *         .supplyAsync(() -> "label for " + ctx.id())
 *         .thenApply(label -> Outcomes.transition("labelled", label));
 * }</pre>
 */
@FunctionalInterface
public interface AsyncWorkflowHandler {
    /**
     * Starts one step.
     *
     * @param context the Flow, its payload and its steps
     * @return a stage that ends with what the Flow does next; when it fails, the step is tried
     *     again
     * @throws Exception if the step could not be started; it is tried again
     */
    CompletionStage<Outcome> handle(WorkflowContext context) throws Exception;
}
