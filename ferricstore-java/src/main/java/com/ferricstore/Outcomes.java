package com.ferricstore;

import java.util.List;

/**
 * Says what becomes of a Flow when a handler has ended: go on, end, try again, hand back, wait for
 * children.
 *
 * <pre>{@code
 * QueueHandler resize = photo -> {
 *     if (photo.payload() == null) {
 *         return Outcomes.fail("no photo"); // trying again would not help
 *     }
 *     return Outcomes.complete(Map.of("width", 640));
 * };
 * }</pre>
 */
public final class Outcomes {
    private Outcomes() {}

    /**
     * Moves the Flow to its next state, where the handler for that state goes on. Only for a {@link
     * WorkflowHandler}.
     *
     * <pre>{@code
     * WorkflowHandler pack = order -> Outcomes.transition("shipping");
     * }</pre>
     *
     * @param toState the next state; register a handler for it, or claim it elsewhere
     * @return the decision; the payload stays as it is
     */
    public static TransitionOutcome transition(String toState) {
        return new TransitionOutcome(toState, null, null, null);
    }

    /**
     * Moves the Flow to its next state with a new payload.
     *
     * <pre>{@code
     * WorkflowHandler pack = order -> Outcomes.transition("shipping", Map.of("box", 12));
     * }</pre>
     *
     * @param toState the next state
     * @param payload the new payload; {@code null} keeps the present one
     * @return the decision
     */
    public static TransitionOutcome transition(String toState, Object payload) {
        return new TransitionOutcome(toState, payload, null, null);
    }

    /**
     * Ends the Flow successfully.
     *
     * <pre>{@code
     * WorkflowHandler ship = order -> Outcomes.complete(Map.of("tracking", "NP-771"));
     * }</pre>
     *
     * @param result what came out; {@code null} for none
     * @return the decision
     */
    public static CompleteOutcome complete(Object result) {
        return new CompleteOutcome(result, null, null);
    }

    /**
     * Reports a failed try. The Flow waits as the type's {@link RetryPolicy} says and is then tried
     * again. Throwing an exception does the same.
     *
     * <pre>{@code
     * WorkflowHandler charge = order -> Outcomes.retry("the card provider answered 503");
     * }</pre>
     *
     * @param error what went wrong; it is kept with the Flow
     * @return the decision
     */
    public static RetryOutcome retry(Object error) {
        return new RetryOutcome(error, null, null);
    }

    /**
     * Hands the Flow back without counting a failed try. <strong>It is ready again at once, and the
     * same worker may take it again in the same round, over and over</strong>: use {@code new
     * ReleaseOutcome(reason, time)} when the reason lasts. After 100 times, or what the type's
     * policy says, handing back counts as a failed try.
     *
     * <p>Needs ferricstore2 0.2.11 or newer.
     *
     * <pre>{@code
     * QueueHandler notMine = job -> job.attributes().isEmpty() ? Outcomes.release() : "done";
     * }</pre>
     *
     * @return the decision
     */
    public static ReleaseOutcome release() {
        return new ReleaseOutcome(null, null);
    }

    /**
     * Hands the Flow back without counting a failed try, and says why. It is ready again at once,
     * as with {@link #release()}: to wait, use {@code new ReleaseOutcome(reason, time)}.
     *
     * <p>Needs ferricstore2 0.2.11 or newer.
     *
     * <p>Wait out a rate limit:
     *
     * <pre>{@code
     * QueueHandler sync = job -> new ReleaseOutcome("rate limited", System.currentTimeMillis() + 30_000);
     * }</pre>
     *
     * @param reason why, kept in the history, 1 to 64 bytes
     * @return the decision
     * @throws IllegalArgumentException if the reason is not 1 to 64 bytes long
     */
    public static ReleaseOutcome release(String reason) {
        return new ReleaseOutcome(reason, null);
    }

    /**
     * Ends the Flow as failed, because another try would not help.
     *
     * <pre>{@code
     * QueueHandler resize = photo -> Outcomes.fail("the file is not an image");
     * }</pre>
     *
     * @param error what went wrong; it is kept with the Flow
     * @return the decision
     */
    public static FailOutcome fail(Object error) {
        return new FailOutcome(error, null, null);
    }

    /**
     * Starts children and lets the Flow wait until all of them have ended. No worker is busy
     * meanwhile. Only for a {@link WorkflowHandler}.
     *
     * <pre>{@code
     * WorkflowHandler split = order -> Outcomes.waitForChildren(
     *         List.of(
     *                 new ChildSpec(order.id() + "-rome", "pack-parcel", "lamp"),
     *                 new ChildSpec(order.id() + "-oslo", "pack-parcel", "chair")),
     *         "waiting-for-parcels", "packed", "needs-help");
     * }</pre>
     *
     * @param children the children, at least one
     * @param waitState the state the Flow waits in; no worker should claim it
     * @param success the state it goes to when all have ended well
     * @param failure the state it goes to when one has failed
     * @return the decision. {@link WaitForChildrenOutcome#builder(List, String, String, String)}
     *     has more settings
     * @throws IllegalArgumentException if there are no children or a state is blank
     */
    public static WaitForChildrenOutcome waitForChildren(
            List<ChildSpec> children, String waitState, String success, String failure) {
        return WaitForChildrenOutcome.builder(children, waitState, success, failure).build();
    }
}
