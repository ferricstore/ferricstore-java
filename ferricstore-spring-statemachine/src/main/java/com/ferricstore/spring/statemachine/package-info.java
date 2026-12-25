/**
 * Lets a Spring state machine decide what a Flow does next. Spring Statemachine holds the rules:
 * states, events, guards and actions. FerricStore holds the work: where every order is, who works
 * on it, the retries and the history.
 *
 * <p>{@code machines} makes the state machine with your rules. Each handler sends it one event:
 *
 * <pre>{@code
 * FerricFlowStateMachine rules =
 *         FerricFlowStateMachine.builder(machines).completeState("shipped").build();
 * Workflow order = new WorkflowClient(client).workflow("ship-order", "created");
 * order.state("created", ctx -> rules.apply(ctx, "PAY"));
 * order.state("paid", ctx -> rules.apply(ctx, "SHIP"));
 * }</pre>
 *
 * <p>{@link com.ferricstore.spring.statemachine.FerricFlowStateMachine} is the adapter, {@link
 * com.ferricstore.spring.statemachine.DeniedTransitionPolicy} says what happens when an event is
 * not allowed, and {@link com.ferricstore.spring.statemachine.FerricStoreStateMachineContext} gives
 * guards and actions access to the Flow.
 */
package com.ferricstore.spring.statemachine;
