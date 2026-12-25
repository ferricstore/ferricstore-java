package com.ferricstore;

import java.util.Objects;

/**
 * One Flow whose completion was refused, while others of the same batch were completed. See {@link
 * CompleteItemsException#failures()}.
 *
 * <pre>{@code
 * ClaimDueOptions next = ClaimDueOptions.builder("send-email", "mailer-1").limit(10).build();
 * CompleteAndClaimResult round =
 *         client.completeAndClaim(CompleteAndClaimOptions.builder(next).build());
 * if (round.completeError() instanceof CompleteItemsException refused) {
 *     for (CompleteItemFailure failure : refused.failures()) {
 *         System.err.println(failure.item().id() + ": " + failure.message());
 *     }
 * }
 * }</pre>
 *
 * @param item the Flow you wanted to complete
 * @param message what the server said
 */
public record CompleteItemFailure(ClaimedItem item, String message) {
    /** Checks that the item is there. */
    public CompleteItemFailure {
        Objects.requireNonNull(item, "item");
        Objects.requireNonNull(message, "message");
    }
}
