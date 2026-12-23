package com.ferricstore;

import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/** What the claims of a worker prefer: partitions asked for before each claim, and the window. */
record ClaimPreference(Supplier<List<String>> partitions, Long windowMs) {
    static final ClaimPreference NONE = new ClaimPreference(List::of, null);

    ClaimPreference {
        Objects.requireNonNull(partitions, "preferPartitions");
        FlowValidation.requireOptionalPositive(windowMs, "preferWindowMs");
    }

    static ClaimPreference of(List<String> partitions, Long windowMs) {
        List<String> copy = requirePartitions(partitions);
        return new ClaimPreference(() -> copy, windowMs);
    }

    ClaimDueOptions.Builder addTo(ClaimDueOptions.Builder claim) {
        claim.preferPartitions(partitions.get());
        return windowMs == null ? claim : claim.preferWindowMs(windowMs);
    }

    static List<String> requirePartitions(List<String> partitions) {
        List<String> copy = ImmutableCopies.list(partitions);
        if (copy.contains("")) {
            throw new IllegalArgumentException("preferPartitions item must not be empty");
        }
        return copy;
    }

    static void append(List<Object> command, ClaimDueOptions options) {
        List<String> partitions = options.preferPartitions();
        if (partitions.isEmpty()) {
            return;
        }
        command.add("PREFER_PARTITIONS");
        command.add(partitions.size());
        command.addAll(partitions);
        if (options.preferWindowMs() != null) {
            command.add("PREFER_WINDOW_MS");
            command.add(options.preferWindowMs());
        }
    }
}
