package com.ferricstore;

import java.util.List;

/**
 * One kind of background job. Get it from {@link QueueClient#queue(String)}.
 *
 * <pre>{@code
 * Queue mails = new QueueClient(client).queue("send-email");
 * mails.enqueue("welcome-ann", Map.of("to", "ann@example.com"));
 * }</pre>
 */
public final class Queue {
    private final FerricStoreClient client;
    private final String type;
    private final String state;

    Queue(FerricStoreClient client, String type, String state) {
        this.client = client;
        this.type = type;
        this.state = state;
    }

    /**
     * Puts one job in. It is stored before this method returns. Putting the same job in twice is
     * fine and makes one job, as long as the payload has the same bytes.
     *
     * <pre>{@code
     * new QueueClient(client).queue("send-email")
     *         .enqueue("receipt-order-1001", Map.of("to", "ann@example.com"));
     * }</pre>
     *
     * @param id the job's name. Build it from what the job is about, so the same job gets the same
     *     name
     * @param payload the input of the work, encoded by the client's codec
     * @return {@code OK} as {@code byte[]}
     * @throws NativeServerException if there is a job of this name with another payload, with the
     *     text "flow idempotency conflict"
     */
    public Object enqueue(String id, Object payload) {
        return client.create(
                CreateOptions.builder(id, type)
                        .state(state)
                        .payload(payload)
                        .idempotent(true)
                        .build());
    }

    /**
     * Puts many jobs in with one request. Each is decided on its own. As with {@link
     * #enqueue(String, Object)}, putting the same job in twice is fine and makes one job.
     *
     * <p><strong>Look at the answer</strong>: a name that another job has, with another payload, is
     * reported as an error for that job. Nothing is thrown.
     *
     * <pre>{@code
     * Object answer = new QueueClient(client).queue("send-email").enqueueMany(List.of(
     *         new CreateItem("letter-5-ann", "ann@example.com"),
     *         new CreateItem("letter-5-bob", "bob@example.com")));
     * long refused = ((List<?>) answer).stream().filter(result -> result instanceof List<?>).count();
     * System.out.println(refused + " names belong to other mails");
     * }</pre>
     *
     * @param items the jobs
     * @return a list with one entry for each job in the same order: {@code ok}, or a list of {@code
     *     error} and the reason. Empty for no jobs
     */
    public Object enqueueMany(List<CreateItem> items) {
        return client.createMany(
                CreateManyOptions.builder(type, items)
                        .state(state)
                        .idempotent(true)
                        .independent(true)
                        .build());
    }

    /**
     * Makes a worker for this queue. It does nothing until you call {@link
     * QueueWorker#runOnce(QueueHandler)} or open a session.
     *
     * <pre>{@code
     * QueueWorker mailer = new QueueClient(client).queue("send-email").worker("mailer-1").concurrency(8);
     * }</pre>
     *
     * @param worker a name for it, which shows in the Flows it holds; use another one for each
     *     process
     * @return the worker, which handles one job at a time
     */
    public QueueWorker worker(String worker) {
        return new QueueWorker(client, type, state, worker);
    }
}
