package com.ferricstore;

/**
 * Your code for one state of a workflow. Return what the Flow does next, one of {@link Outcomes};
 * when it throws, the step is tried again as the type's {@link RetryPolicy} says.
 *
 * <p>A step may run twice, for example when a worker crashes after the work and before the answer.
 * Put what must not happen twice into {@link WorkflowContext#step(String,
 * java.util.concurrent.Callable, String, Class)}.
 *
 * <pre>{@code
 * WorkflowHandler pack = ctx -> {
 *     Map<?, ?> order = (Map<?, ?>) ctx.payload();
 *     if (order.get("items") == null) {
 *         return Outcomes.fail("an order without items");
 *     }
 *     return Outcomes.transition("packed");
 * };
 * }</pre>
 */
@FunctionalInterface
public interface WorkflowHandler {
    /**
     * Does one step. The worker holds the Flow for as long as this runs, unless you turned {@link
     * WorkflowWorker#leaseRenewal(boolean)} off.
     *
     * @param context the Flow, its payload and its steps
     * @return what the Flow does next. {@code null}, or a value that the codec cannot encode, ends
     *     the Flow as failed, as another try would end the same way
     * @throws Exception for a failed try. The message and the class of the exception are stored
     *     with the Flow
     */
    Outcome handle(WorkflowContext context) throws Exception;
}
