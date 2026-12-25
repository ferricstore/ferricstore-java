package com.ferricstore.spring.statemachine;

/**
 * What happens to a Flow when the state machine does not accept the event, for example because a
 * guard said no.
 *
 * <p>A guard that waits for stock says no until there is some, so try again:
 *
 * <pre>{@code
 * FerricFlowStateMachine rules = FerricFlowStateMachine.builder(machines)
 *         .deniedPolicy(DeniedTransitionPolicy.RETRY)
 *         .build();
 * }</pre>
 */
public enum DeniedTransitionPolicy {
    /**
     * The Flow ends as failed, with the state and the event in its error. The default: an event
     * that is not allowed is usually a mistake in the program.
     */
    FAIL,
    /**
     * The Flow waits as its type's retry policy says and gets the event again. Right when a guard
     * can say yes later.
     */
    RETRY,
    /**
     * The call throws a {@link com.ferricstore.FerricStoreException}, so your handler can decide.
     * When the handler lets it out, the Flow is tried again as with {@link #RETRY}.
     */
    THROW
}
