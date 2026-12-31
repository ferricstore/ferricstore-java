package com.ferricstore;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/**
 * What the claims of a worker prefer: partitions and states asked for before each claim, and the
 * shared starvation window.
 */
record ClaimPreference(
        Supplier<List<String>> partitions,
        boolean explicitPartitions,
        Supplier<List<String>> states,
        boolean explicitStates,
        Long windowMs) {
    static final int MAX_PREFER_PARTITIONS = 16;
    static final int MAX_PREFER_STATES = 16;
    static final int MAX_PREFER_COMBINATIONS = 64;
    static final ClaimPreference NONE = new ClaimPreference(List::of, false, List::of, false, null);

    ClaimPreference {
        Objects.requireNonNull(partitions, "preferPartitions");
        Objects.requireNonNull(states, "preferStates");
        FlowValidation.requireOptionalPositive(windowMs, "preferWindowMs");
    }

    ClaimPreference withPartitions(List<String> values) {
        List<String> copy = requirePartitions(values);
        return new ClaimPreference(() -> copy, !copy.isEmpty(), states, explicitStates, windowMs);
    }

    ClaimPreference withPartitions(Supplier<List<String>> supplier) {
        Objects.requireNonNull(supplier, "preferPartitions");
        return new ClaimPreference(supplier, true, states, explicitStates, windowMs);
    }

    ClaimPreference withStates(List<String> values) {
        List<String> copy = requireStates(values);
        return new ClaimPreference(
                partitions, explicitPartitions, () -> copy, !copy.isEmpty(), windowMs);
    }

    ClaimPreference withStates(Supplier<List<String>> supplier) {
        Objects.requireNonNull(supplier, "preferStates");
        return new ClaimPreference(partitions, explicitPartitions, supplier, true, windowMs);
    }

    ClaimPreference withWindowMs(long value) {
        FlowValidation.requirePositive(value, "preferWindowMs");
        return new ClaimPreference(partitions, explicitPartitions, states, explicitStates, value);
    }

    List<String> currentStates() {
        return requireStates(states.get());
    }

    ClaimDueOptions.Builder addTo(
            ClaimDueOptions.Builder claim,
            List<String> poolPartitions,
            List<String> resolvedStates) {
        List<String> prefPartitions =
                poolPartitions != null ? poolPartitions : requirePartitions(partitions.get());
        List<String> prefStates =
                resolvedStates != null ? resolvedStates : requireStates(states.get());
        claim.preferPartitions(prefPartitions);
        claim.preferStates(prefStates);
        return windowMs == null ? claim : claim.preferWindowMs(windowMs);
    }

    static List<String> requirePartitions(List<String> partitions) {
        List<String> copy = ImmutableCopies.list(partitions);
        if (copy.contains("")) {
            throw new IllegalArgumentException("preferPartitions item must not be empty");
        }
        return copy;
    }

    static List<String> requireStates(List<String> states) {
        List<String> copy = ImmutableCopies.list(states);
        if (copy.isEmpty()) {
            return copy;
        }
        if (copy.size() > MAX_PREFER_STATES) {
            throw new IllegalArgumentException(
                    "preferStates cannot exceed " + MAX_PREFER_STATES + " items");
        }
        Set<String> seen = new HashSet<>(copy.size());
        for (String state : copy) {
            if (state.isEmpty() || state.isBlank()) {
                throw new IllegalArgumentException("preferStates item must not be blank");
            }
            String lower = state.toLowerCase(Locale.ROOT);
            if ("running".equals(lower) || "any".equals(lower)) {
                throw new IllegalArgumentException(
                        "preferStates cannot contain reserved state '" + state + "'");
            }
            if (!seen.add(state)) {
                throw new IllegalArgumentException("preferStates must contain unique values");
            }
        }
        return copy;
    }

    static void requireCompatible(
            List<String> preferPartitions,
            List<String> preferStates,
            String state,
            List<String> states) {
        long combinations =
                (long) Math.max(1, preferPartitions.size()) * Math.max(1, preferStates.size());
        if (combinations > MAX_PREFER_COMBINATIONS) {
            throw new IllegalArgumentException(
                    "preferPartitions and preferStates product cannot exceed "
                            + MAX_PREFER_COMBINATIONS
                            + " (got "
                            + combinations
                            + ")");
        }
        if (preferStates.isEmpty()) {
            return;
        }
        if (!states.isEmpty()) {
            Set<String> allowed = new HashSet<>(states);
            for (String preferred : preferStates) {
                if (!allowed.contains(preferred)) {
                    throw new IllegalArgumentException(
                            "preferStates state '" + preferred + "' is not in states");
                }
            }
        } else if (state != null) {
            for (String preferred : preferStates) {
                if (!state.equals(preferred)) {
                    throw new IllegalArgumentException(
                            "preferStates state '"
                                    + preferred
                                    + "' does not match claimed state '"
                                    + state
                                    + "'");
                }
            }
        }
    }

    static void append(List<Object> command, ClaimDueOptions options) {
        List<String> partitions = options.preferPartitions();
        List<String> states = options.preferStates();
        if (partitions.isEmpty() && states.isEmpty()) {
            return;
        }
        if (!partitions.isEmpty()) {
            command.add("PREFER_PARTITIONS");
            command.add(partitions.size());
            command.addAll(partitions);
        }
        if (!states.isEmpty()) {
            command.add("PREFER_STATES");
            command.add(states.size());
            command.addAll(states);
        }
        if (options.preferWindowMs() != null) {
            command.add("PREFER_WINDOW_MS");
            command.add(options.preferWindowMs());
        }
    }

    static FerricStoreException translateHttpRefusal(
            ClaimDueOptions options, FerricStoreException error) {
        if (options.preferStates().isEmpty()
                || error instanceof ClaimPreferenceUnsupportedException) {
            return error;
        }
        String message = error.getMessage();
        String lower = message == null ? "" : message.toLowerCase(Locale.ROOT);
        boolean unsupported =
                (lower.contains("unknown")
                                && (lower.contains("prefer_states") || lower.contains("option")))
                        || (lower.contains("unsupported") && lower.contains("prefer_states"))
                        || lower.contains("syntax error")
                        || lower.contains("unrecognized option");
        if (unsupported) {
            return new ClaimPreferenceUnsupportedException(
                    "FerricStore server does not support preferStates; requires ferricstore2"
                            + " 0.2.18 or newer: "
                            + message,
                    error);
        }
        return error;
    }
}
