package com.ferricstore;

/**
 * What happened when a worker was drained.
 *
 * <pre>{@code
 * QueueWorkerSession session = new QueueClient(client).queue("send-email")
 *         .worker("mailer-1").openSession(mail -> "sent");
 * WorkerDrainResult stopped = session.drain();
 * if (stopped.timedOut()) {
 *     System.err.println("some handlers did not finish in time");
 * }
 * }</pre>
 *
 * @param released how many Flows were handed back
 * @param timedOut {@code true} if handlers were interrupted because the time was up
 */
public record WorkerDrainResult(int released, boolean timedOut) {}
