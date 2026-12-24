package com.ferricstore;

/**
 * What a handler decides about its Flow. {@link Outcomes} makes them.
 *
 * <pre>{@code
 * WorkflowHandler checkPayment = order -> {
 *     boolean paid = String.valueOf(order.payload()).contains("paid");
 *     Outcome next = paid ? Outcomes.transition("packing") : Outcomes.retry("not paid yet");
 *     return next;
 * };
 * }</pre>
 */
public sealed interface Outcome
        permits TransitionOutcome,
                CompleteOutcome,
                RetryOutcome,
                ReleaseOutcome,
                FailOutcome,
                WaitForChildrenOutcome {}
