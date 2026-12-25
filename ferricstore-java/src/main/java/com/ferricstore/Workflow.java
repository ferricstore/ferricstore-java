package com.ferricstore;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One kind of work with several states, and your code for each of them. Get it from {@link
 * WorkflowClient#workflow(String, String)}.
 *
 * <pre>{@code
 * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
 * order.state("paid", ctx -> Outcomes.transition("packed"));
 * order.state("packed", ctx -> Outcomes.complete("shipped"));
 * }</pre>
 */
public final class Workflow {
    private final FerricStoreClient client;
    private final String type;
    private final String initialState;
    private final Map<String, WorkflowHandler> handlers = new LinkedHashMap<>();
    private final Map<String, AsyncWorkflowHandler> asyncHandlers = new LinkedHashMap<>();

    Workflow(FerricStoreClient client, String type, String initialState) {
        this.client = client;
        this.type = type;
        this.initialState = initialState;
    }

    /**
     * Adds your code for one state, or replaces it.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> {
     *     System.out.println("pack " + ctx.id());
     *     return Outcomes.transition("packed");
     * });
     * }</pre>
     *
     * @param name the state
     * @param handler what to do with a Flow in this state
     * @return this workflow, so calls can be chained
     */
    public Workflow state(String name, WorkflowHandler handler) {
        handlers.put(name, handler);
        asyncHandlers.remove(name);
        return this;
    }

    /**
     * Adds code for one state that ends later, or replaces it. Use it when your handler calls other
     * systems without blocking.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.stateAsync("paid", ctx -> CompletableFuture
     *         .supplyAsync(() -> "label for " + ctx.id())
     *         .thenApply(label -> Outcomes.transition("packed", label)));
     * }</pre>
     *
     * @param name the state
     * @param handler what to do with a Flow in this state; it must not block
     * @return this workflow, so calls can be chained
     */
    public Workflow stateAsync(String name, AsyncWorkflowHandler handler) {
        asyncHandlers.put(name, handler);
        handlers.remove(name);
        return this;
    }

    /**
     * Creates a Flow in the first state. It is stored before this method returns. Starting the same
     * Flow twice is fine and makes one, as long as the payload has the same bytes: see {@link
     * JsonCodec} for maps with several entries.
     *
     * <p>For a partition, a start time or attributes, create it yourself with {@link
     * FerricStoreClient#create(CreateOptions)} and the same type and state.
     *
     * <pre>{@code
     * new WorkflowClient(client).workflow("ship-order", "paid")
     *         .start("order-1001", Map.of("items", List.of("lamp")));
     * }</pre>
     *
     * @param id the Flow's name. Build it from what the Flow is about, such as the order number
     * @param payload the input, encoded by the client's codec
     * @return {@code OK} as {@code byte[]}
     * @throws NativeServerException if there is a Flow of this name with another payload, with the
     *     text "flow idempotency conflict"
     */
    public Object start(String id, Object payload) {
        return client.create(
                CreateOptions.builder(id, type)
                        .state(initialState)
                        .payload(payload)
                        .idempotent(true)
                        .build());
    }

    /**
     * Makes a worker for some or all states. It does nothing until you call {@link
     * WorkflowWorker#runOnce()} or open a session.
     *
     * <p>One process packs, another one ships:
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * order.state("paid", ctx -> Outcomes.transition("packed"));
     * order.state("packed", ctx -> Outcomes.complete("shipped"));
     * WorkflowWorker packer = order.worker("packer-1", List.of("paid"));
     * WorkflowWorker shipper = order.worker("shipper-1", List.of("packed"));
     * }</pre>
     *
     * @param worker a name for it, which shows in the Flows it holds; use another one for each
     *     process
     * @param states the states it works on, in this order; {@code null} for every state that has a
     *     handler by now
     * @return the worker, which handles one Flow at a time and holds it for 30 seconds
     */
    public WorkflowWorker worker(String worker, List<String> states) {
        return new WorkflowWorker(
                client,
                type,
                worker,
                states == null ? registeredStates() : states,
                handlers,
                asyncHandlers);
    }

    private List<String> registeredStates() {
        java.util.LinkedHashSet<String> names = new java.util.LinkedHashSet<>(handlers.keySet());
        names.addAll(asyncHandlers.keySet());
        return List.copyOf(names);
    }
}
