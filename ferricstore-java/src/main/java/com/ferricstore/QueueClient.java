package com.ferricstore;

/**
 * Background jobs with one step: put work in, let workers take it out. Each job is a Flow, so it
 * survives crashes, is retried, and can be looked up later. For work with several steps use a
 * {@link WorkflowClient}.
 *
 * <pre>{@code
 * QueueClient queues = new QueueClient(client);
 * Queue mails = queues.queue("send-email");
 * mails.enqueue("welcome-ann", "ann@example.com");
 * QueueWorkerResult done = mails.worker("mailer-1").runOnce(mail -> {
 *     sendEmail(String.valueOf(mail.payload()));
 *     return "sent";
 * });
 * System.out.println(done.completed() + " mails sent");
 * }</pre>
 */
public final class QueueClient {
    private final FerricStoreClient client;

    /**
     * Makes queues that use a connection you have.
     *
     * <pre>{@code
     * QueueClient queues = new QueueClient(client);
     * }</pre>
     *
     * @param client the connection; closing it is up to you
     */
    public QueueClient(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Names a queue. Nothing is sent: a queue exists as soon as a job is in it.
     *
     * <pre>{@code
     * Queue videos = new QueueClient(client).queue("encode-video");
     * }</pre>
     *
     * @param type the kind of work, a name of your own
     * @return the queue
     */
    public Queue queue(String type) {
        return new Queue(client, type, "queued");
    }

    /**
     * Names a queue whose jobs wait in another state than {@code queued}. Use it to take one state
     * of a larger workflow out with a plain worker.
     *
     * <pre>{@code
     * Queue toPack = new QueueClient(client).queue("ship-order", "paid");
     * }</pre>
     *
     * @param type the kind of work
     * @param state the state new jobs get and workers claim from
     * @return the queue
     */
    public Queue queue(String type, String state) {
        return new Queue(client, type, state);
    }
}
