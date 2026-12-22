package com.ferricstore;

import java.util.Objects;

/** One Flow the server refused to take back in {@code FLOW.RELEASE_MANY}. */
public record ReleaseItemFailure(ClaimedItem item, String message) {
    public ReleaseItemFailure {
        Objects.requireNonNull(item, "item");
        Objects.requireNonNull(message, "message");
    }
}
