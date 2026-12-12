package com.ferricstore;

import java.util.Objects;

/** One completion rejected by the server during {@code FLOW.COMPLETE_AND_CLAIM}. */
public record CompleteItemFailure(ClaimedItem item, String message) {
    public CompleteItemFailure {
        Objects.requireNonNull(item, "item");
        Objects.requireNonNull(message, "message");
    }
}
