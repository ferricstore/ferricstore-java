package com.ferricstore;

/**
 * Your code for one job.
 *
 * <p>What it returns becomes the job's result, and the job is completed. {@link Outcomes} say
 * something else: {@link Outcomes#retry(Object)}, {@link Outcomes#fail(Object)}, {@link
 * Outcomes#release(String)}. When it throws, the job is tried again as the type's {@link
 * RetryPolicy} says.
 *
 * <p>A job may run twice, for example when a worker crashes after the work and before the answer.
 * So write the handler so that a second run does no harm.
 *
 * <pre>{@code
 * QueueHandler sendMail = mail -> {
 *     Map<?, ?> input = mail.payloadAs(Map.class);
 *     if (input.get("to") == null) {
 *         return Outcomes.fail("no address"); // trying again would not help
 *     }
 *     sendEmail(String.valueOf(input.get("to")));
 *     return Map.of("sent", true);
 * };
 * }</pre>
 */
@FunctionalInterface
public interface QueueHandler {
    /**
     * Does one job. The worker holds the job for as long as this runs, unless you turned {@link
     * QueueWorker#leaseRenewal(boolean)} off.
     *
     * @param job the job, with its payload
     * @return the result, any object your codec can encode; {@code null} for none; or an {@link
     *     Outcome}. A result that the codec cannot encode ends the job as failed. A {@link
     *     TransitionOutcome} or {@link WaitForChildrenOutcome} is refused: a queue has one step
     * @throws Exception for a failed try. The message and the class of the exception are stored
     *     with the job
     */
    Object handle(FlowRecord job) throws Exception;
}
