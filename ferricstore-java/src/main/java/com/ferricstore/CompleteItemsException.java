package com.ferricstore;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Raised or reported on {@link CompleteAndClaimResult#completeError()} when the server rejected one
 * or more completion items while accepting the rest.
 */
public final class CompleteItemsException extends FerricStoreException {
    private static final long serialVersionUID = 1L;
    private final transient List<CompleteItemFailure> failures;

    public CompleteItemsException(List<CompleteItemFailure> failures) {
        super(formatMessage(failures));
        this.failures = List.copyOf(Objects.requireNonNull(failures, "failures"));
    }

    /** Returns the rejected items in request order. */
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
