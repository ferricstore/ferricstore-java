package com.ferricstore;

/**
 * What one round of a queue worker did.
 *
 * <pre>{@code
 * QueueWorkerResult done = new QueueClient(client).queue("send-email").worker("mailer-1")
 *         .runOnce(mail -> "sent");
 * if (done.retried() + done.failed() > 0) {
 *     System.err.println(done.retried() + " mails will be tried again, " + done.failed() + " failed");
 * }
 * }</pre>
 *
 * @param claimed how many jobs it took
 * @param completed how many ended well
 * @param retried how many failed and will be tried again, or have used up their tries
 * @param failed how many the handler ended with {@link Outcomes#fail(Object)}
 * @param released how many the handler handed back with {@link Outcomes#release(String)}
 */
public record QueueWorkerResult(int claimed, int completed, int retried, int failed, int released) {
    /**
     * A result without jobs that were handed back.
     *
     * <pre>{@code
     * QueueWorkerResult empty = new QueueWorkerResult(0, 0, 0, 0);
     * }</pre>
     *
     * @param claimed how many jobs it took
     * @param completed how many ended well
     * @param retried how many failed and will be tried again
     * @param failed how many ended as failed
     */
    public QueueWorkerResult(int claimed, int completed, int retried, int failed) {
        this(claimed, completed, retried, failed, 0);
    }
}
