package com.ferricstore.spring.statemachine;

import com.ferricstore.FerricStoreException;
import com.ferricstore.Outcome;
import com.ferricstore.Outcomes;
import com.ferricstore.WorkflowContext;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.statemachine.StateMachine;
import org.springframework.statemachine.StateMachineEventResult;
import org.springframework.statemachine.config.StateMachineFactory;
import org.springframework.statemachine.support.DefaultStateMachineContext;
import reactor.core.publisher.Mono;

/**
 * Lets a Spring state machine decide what a Flow does next. You keep your states, events, guards
 * and actions in Spring Statemachine; FerricStore remembers where every Flow is, runs it on one
 * worker at a time, and tries again after a crash.
 *
 * <p>Use it when you have such a machine already, or when the rules about which event is allowed in
 * which state are the hard part. Otherwise a {@link com.ferricstore.WorkflowClient} alone is less
 * to learn.
 *
 * <p>For each event, a fresh machine is put into the Flow's present state and gets the event. Where
 * it ends up is the Flow's next state. Nothing else of the machine is kept, so store what the next
 * step needs in the Flow and not in the machine's extended state.
 *
 * <p>An order is paid, then shipped. The rules are in the machine that {@code machines} makes:
 *
 * <pre>{@code
 * FerricFlowStateMachine rules = FerricFlowStateMachine.builder(machines)
 *         .completeState("shipped")
 *         .build();
 * Workflow order = new WorkflowClient(client).workflow("ship-order", "created");
 * order.state("created", ctx -> rules.apply(ctx, "PAY"));
 * order.state("paid", ctx -> rules.apply(ctx, "SHIP"));
 * order.start("order-1001", "lamp");
 * order.worker("shipper-1", null).runOnce();
 * }</pre>
 */
public final class FerricFlowStateMachine {
    private final StateMachineFactory<String, String> factory;
    private final Set<String> completeStates;
    private final Set<String> failStates;
    private final Set<String> retryStates;
    private final DeniedTransitionPolicy deniedPolicy;

    private FerricFlowStateMachine(Builder builder) {
        this.factory = builder.factory;
        this.completeStates = Set.copyOf(builder.completeStates);
        this.failStates = Set.copyOf(builder.failStates);
        this.retryStates = Set.copyOf(builder.retryStates);
        this.deniedPolicy = builder.deniedPolicy;
    }

    /**
     * Starts the description of which states end a Flow.
     *
     * <pre>{@code
     * FerricFlowStateMachine rules = FerricFlowStateMachine.builder(machines)
     *         .completeState("shipped")
     *         .retryState("payment-pending")
     *         .build();
     * }</pre>
     *
     * @param factory the state machine that Spring has built from your
     *     {@code @EnableStateMachineFactory} class. States and events are texts
     * @return a new builder
     * @throws IllegalArgumentException if the factory is {@code null}
     */
    public static Builder builder(StateMachineFactory<String, String> factory) {
        return new Builder(factory);
    }

    /**
     * Sends an event to the machine and says what the Flow does next. Call it in a workflow handler
     * and return what it gives you.
     *
     * <pre>{@code
     * FerricFlowStateMachine rules = FerricFlowStateMachine.builder(machines).build();
     * WorkflowHandler created = ctx -> rules.apply(ctx, "PAY");
     * }</pre>
     *
     * @param context the Flow the handler works on
     * @param event the event
     * @return where the Flow goes: to the machine's new state; or to its end, or to another try,
     *     when the new state is one of those you named in the builder. When the machine did not
     *     accept the event, or stayed in its state, {@link DeniedTransitionPolicy} decides
     * @throws FerricStoreException if the event was not accepted and the policy is {@link
     *     DeniedTransitionPolicy#THROW}
     */
    public Outcome apply(WorkflowContext context, String event) {
        return apply(context, event, null);
    }

    /**
     * Sends an event to the machine and gives the Flow a result, in case it ends well with this
     * event.
     *
     * <pre>{@code
     * FerricFlowStateMachine rules =
     *         FerricFlowStateMachine.builder(machines).completeState("shipped").build();
     * WorkflowHandler paid = ctx -> rules.apply(ctx, "SHIP", Map.of("tracking", "NP-771"));
     * }</pre>
     *
     * @param context the Flow the handler works on
     * @param event the event
     * @param terminalResult the result to keep when the machine reaches a complete state, otherwise
     *     not used; {@code null} keeps the name of the state, as {@code {"state": "shipped"}}
     * @return where the Flow goes, as {@link #apply(WorkflowContext, String)} says
     * @throws FerricStoreException if the event was not accepted and the policy is {@link
     *     DeniedTransitionPolicy#THROW}
     */
    public Outcome apply(WorkflowContext context, String event, Object terminalResult) {
        StateMachine<String, String> machine = factory.getStateMachine(context.id());
        restore(machine, context.state());

        Message<String> message =
                MessageBuilder.withPayload(event)
                        .setHeader(FerricStoreStateMachineHeaders.CLIENT, context.client())
                        .setHeader(FerricStoreStateMachineHeaders.WORKFLOW_CONTEXT, context)
                        .setHeader(FerricStoreStateMachineHeaders.FLOW_RECORD, context.job())
                        .build();

        List<StateMachineEventResult<String, String>> results =
                machine.sendEventCollect(Mono.just(message)).block();
        if (results == null
                || results.stream()
                        .noneMatch(
                                result ->
                                        result.getResultType()
                                                == StateMachineEventResult.ResultType.ACCEPTED)) {
            return denied(context, event);
        }

        String target = machine.getState().getId();
        if (target == null || target.equals(context.state())) {
            return denied(context, event);
        }
        if (completeStates.contains(target)) {
            return Outcomes.complete(
                    terminalResult == null ? Map.of("state", target) : terminalResult);
        }
        if (failStates.contains(target)) {
            return Outcomes.fail(Map.of("state", target, "event", event));
        }
        if (retryStates.contains(target)) {
            return Outcomes.retry(Map.of("state", target, "event", event));
        }
        return Outcomes.transition(target);
    }

    private void restore(StateMachine<String, String> machine, String state) {
        machine.stopReactively().block();
        DefaultStateMachineContext<String, String> context =
                new DefaultStateMachineContext<>(state, null, Map.of(), null);
        machine.getStateMachineAccessor()
                .doWithAllRegions(access -> access.resetStateMachineReactively(context).block());
        machine.startReactively().block();
    }

    private Outcome denied(WorkflowContext context, String event) {
        Map<String, Object> error =
                Map.of(
                        "message",
                        "Spring Statemachine denied transition",
                        "id",
                        context.id(),
                        "state",
                        context.state(),
                        "event",
                        event);
        return switch (deniedPolicy) {
            case FAIL -> Outcomes.fail(error);
            case RETRY -> Outcomes.retry(error);
            case THROW ->
                    throw new FerricStoreException(
                            "Spring Statemachine denied transition "
                                    + context.state()
                                    + " --"
                                    + event);
        };
    }

    /**
     * Collects the settings for {@link FerricFlowStateMachine}. Every method returns the builder,
     * so calls can be chained.
     *
     * <pre>{@code
     * FerricFlowStateMachine rules = FerricFlowStateMachine.builder(machines)
     *         .completeState("shipped")
     *         .failState("lost")
     *         .retryState("payment-pending")
     *         .deniedPolicy(DeniedTransitionPolicy.RETRY)
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final StateMachineFactory<String, String> factory;
        private final Set<String> completeStates = new LinkedHashSet<>(Set.of("completed"));
        private final Set<String> failStates = new LinkedHashSet<>(Set.of("failed"));
        private final Set<String> retryStates = new LinkedHashSet<>();
        private DeniedTransitionPolicy deniedPolicy = DeniedTransitionPolicy.FAIL;

        private Builder(StateMachineFactory<String, String> factory) {
            if (factory == null) {
                throw new IllegalArgumentException("factory cannot be null");
            }
            this.factory = factory;
        }

        /**
         * Adds a state that ends the Flow successfully. {@code completed} always is one.
         *
         * @param state a state of your machine
         * @return this builder
         * @throws IllegalArgumentException if the state is blank
         */
        public Builder completeState(String state) {
            completeStates.add(requiredState(state));
            return this;
        }

        /**
         * Adds a state that ends the Flow as failed. {@code failed} always is one.
         *
         * @param state a state of your machine
         * @return this builder
         * @throws IllegalArgumentException if the state is blank
         */
        public Builder failState(String state) {
            failStates.add(requiredState(state));
            return this;
        }

        /**
         * Adds a state that means "not now": the Flow stays in the state it had, waits as the
         * type's {@link com.ferricstore.RetryPolicy} says, and gets the event again. It counts as a
         * failed try.
         *
         * @param state a state of your machine
         * @return this builder
         * @throws IllegalArgumentException if the state is blank
         */
        public Builder retryState(String state) {
            retryStates.add(requiredState(state));
            return this;
        }

        /**
         * What to do when the machine does not accept the event.
         *
         * @param policy the default is {@link DeniedTransitionPolicy#FAIL}
         * @return this builder
         * @throws IllegalArgumentException if the policy is {@code null}
         */
        public Builder deniedPolicy(DeniedTransitionPolicy policy) {
            if (policy == null) {
                throw new IllegalArgumentException("policy cannot be null");
            }
            this.deniedPolicy = policy;
            return this;
        }

        /**
         * Makes the adapter. One is enough for the whole application; several threads may use it.
         *
         * @return the adapter
         */
        public FerricFlowStateMachine build() {
            return new FerricFlowStateMachine(this);
        }

        private static String requiredState(String state) {
            if (state == null || state.isBlank()) {
                throw new IllegalArgumentException("state cannot be blank");
            }
            return state;
        }
    }
}
