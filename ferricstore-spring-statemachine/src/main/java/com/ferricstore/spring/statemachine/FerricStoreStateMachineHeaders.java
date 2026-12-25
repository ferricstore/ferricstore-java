package com.ferricstore.spring.statemachine;

/**
 * The names under which {@link FerricFlowStateMachine} puts the Flow into the headers of an event.
 * {@link FerricStoreStateMachineContext} reads them for you; you need the names only in code that
 * sees the message and not the state context, such as an interceptor.
 *
 * <p>Say in the log which Flow an event belongs to:
 *
 * <pre>{@code
 * void log(Message<String> event) {
 *     FlowRecord flow = event.getHeaders()
 *             .get(FerricStoreStateMachineHeaders.FLOW_RECORD, FlowRecord.class);
 *     System.out.println(flow.id() + " gets the event " + event.getPayload());
 * }
 * }</pre>
 */
public final class FerricStoreStateMachineHeaders {
    /** The header with the {@link com.ferricstore.FerricStoreClient}. */
    public static final String CLIENT = "ferricstore.client";

    /** The header with the {@link com.ferricstore.WorkflowContext} of the handler. */
    public static final String WORKFLOW_CONTEXT = "ferricstore.workflowContext";

    /** The header with the {@link com.ferricstore.FlowRecord} the worker claimed. */
    public static final String FLOW_RECORD = "ferricstore.flowRecord";

    private FerricStoreStateMachineHeaders() {}
}
