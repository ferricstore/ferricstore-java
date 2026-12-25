package com.ferricstore;

/**
 * Work with several steps: an order that is paid, packed and shipped. You write one handler for
 * each state, and the server remembers where every Flow is, through crashes and days of waiting.
 * For one step a {@link QueueClient} is enough.
 *
 * <pre>{@code
 * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
 * order.state("paid", ctx -> Outcomes.transition("packed", Map.of("box", 12)));
 * order.state("packed", ctx -> Outcomes.complete("shipped"));
 * order.start("order-1001", Map.of("items", List.of("lamp")));
 * WorkflowWorker worker = order.worker("shipper-1", null);
 * while (worker.runOnce() > 0) {
 *     System.out.println("one more step done");
 * }
 * }</pre>
 */
public final class WorkflowClient {
    private final FerricStoreClient client;

    /**
     * Makes workflows that use a connection you have.
     *
     * <pre>{@code
     * WorkflowClient workflows = new WorkflowClient(client);
     * }</pre>
     *
     * @param client the connection; closing it is up to you
     */
    public WorkflowClient(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Names a workflow. Nothing is sent. Then add a handler for each state.
     *
     * <pre>{@code
     * Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
     * }</pre>
     *
     * @param type the kind of work, a name of your own
     * @param initialState the state a new Flow starts in; {@code null} means {@code queued}
     * @return the workflow, still without handlers
     */
    public Workflow workflow(String type, String initialState) {
        return new Workflow(client, type, initialState == null ? "queued" : initialState);
    }
}
