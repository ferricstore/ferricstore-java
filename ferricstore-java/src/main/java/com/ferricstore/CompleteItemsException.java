package com.ferricstore;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Some of the Flows you wanted to complete in one batch were refused; the others are completed.
 *
 * <p>Read {@link #failures()} for the refused ones. A lost claim is the usual reason: another
 * worker will do that Flow again, so do not complete it another way.
 *
 * <pre>{@code
 * ClaimDueOptions next = ClaimDueOptions.builder("ship-order", "worker-1").limit(10).build();
 * CompleteAndClaimResult round =
 *         client.completeAndClaim(CompleteAndClaimOptions.builder(next).build());
 * if (round.completeError() instanceof CompleteItemsException refused) {
 *     refused.failures().forEach(failure ->
 *             System.err.println(failure.item().id() + ": " + failure.message()));
 * }
 * }</pre>
 */
public final class CompleteItemsException extends FerricStoreException {
    private static final long serialVersionUID = 1L;
    private final transient List<CompleteItemFailure> failures;

    /**
     * Makes the exception; the SDK does this from the server's answer.
     *
     * @param failures the refused Flows, each with the reason
     */
    public CompleteItemsException(List<CompleteItemFailure> failures) {
        super(formatMessage(failures));
        this.failures = List.copyOf(Objects.requireNonNull(failures, "failures"));
    }

    /**
     * The Flows that were refused, in the order you gave them.
     *
     * @return each refused item with the reason
     */
    public List<CompleteItemFailure> failures() {
        return failures;
    }

    private static String formatMessage(List<CompleteItemFailure> failures) {
        Objects.requireNonNull(failures, "failures");
        if (failures.isEmpty()) {
            return "ferricstore completions were rejected";
        }
        String details =
                failures.stream()
                        .map(failure -> failure.item().id() + ": " + failure.message())
                        .collect(Collectors.joining("; "));
        return "ferricstore rejected " + failures.size() + " completions (" + details + ")";
    }
}
