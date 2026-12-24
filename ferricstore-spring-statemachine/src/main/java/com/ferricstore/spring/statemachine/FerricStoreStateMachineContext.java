package com.ferricstore.spring.statemachine;

import com.ferricstore.FerricStoreClient;
import com.ferricstore.FlowRecord;
import com.ferricstore.WorkflowContext;
import org.springframework.statemachine.StateContext;

/**
 * Gives the guards and actions of your state machine access to the Flow they run for.
 *
 * <p>A guard that looks at the order:
 *
 * <pre>{@code
 * Guard<String, String> hasItems = context -> {
 *     Object order = FerricStoreStateMachineContext.workflowContext(context).payload();
 *     return order instanceof Map<?, ?> fields && fields.containsKey("items");
 * };
 * }</pre>
 */
public final class FerricStoreStateMachineContext {
    private FerricStoreStateMachineContext() {}

    /**
     * The client of the worker, for other commands from a guard or an action.
     *
     * <pre>{@code
     * Action<String, String> notifyWarehouse = context ->
     *         FerricStoreStateMachineContext.client(context)
     *                 .create(CreateOptions.builder(
     *                                 "pack-" + FerricStoreStateMachineContext.flowRecord(context).id(),
     *                                 "pack-parcel")
     *                         .idempotent(true)
     *                         .build());
     * }</pre>
     *
     * @param context what Spring gives to a guard or an action
     * @return the client; do not close it
     * @throws IllegalStateException if the event did not come from {@link FerricFlowStateMachine}
     */
    public static FerricStoreClient client(StateContext<String, String> context) {
        return header(context, FerricStoreStateMachineHeaders.CLIENT, FerricStoreClient.class);
    }

    /**
     * The context of the workflow handler, with the payload, the named values and the durable
     * steps.
     *
     * <pre>{@code
     * Action<String, String> log = context -> System.out.println(
     *         "shipping " + FerricStoreStateMachineContext.workflowContext(context).id());
     * }</pre>
     *
     * @param context what Spring gives to a guard or an action
     * @return the handler's context
     * @throws IllegalStateException if the event did not come from {@link FerricFlowStateMachine}
     */
    public static WorkflowContext workflowContext(StateContext<String, String> context) {
        return header(
                context, FerricStoreStateMachineHeaders.WORKFLOW_CONTEXT, WorkflowContext.class);
    }

    /**
     * The Flow as the worker claimed it, for example to see how often it was tried.
     *
     * <pre>{@code
     * Guard<String, String> notTooOften = context ->
     *         (Long) FerricStoreStateMachineContext.flowRecord(context).raw().get("attempts") < 3;
     * }</pre>
     *
     * @param context what Spring gives to a guard or an action
     * @return the Flow
     * @throws IllegalStateException if the event did not come from {@link FerricFlowStateMachine}
     */
    public static FlowRecord flowRecord(StateContext<String, String> context) {
        return header(context, FerricStoreStateMachineHeaders.FLOW_RECORD, FlowRecord.class);
    }

    private static <T> T header(StateContext<String, String> context, String name, Class<T> type) {
        Object value = context.getMessageHeader(name);
        if (type.isInstance(value)) {
            return type.cast(value);
        }
        throw new IllegalStateException("missing Spring Statemachine header " + name);
    }
}
