package com.ferricstore;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Locale;

/** How long a command asks the server to wait, on top of the usual request timeout. */
record BlockingBudget(Duration extension, boolean disableDefault) {
    static final BlockingBudget NONE = new BlockingBudget(Duration.ZERO, false);
    private static final BlockingBudget DISABLE_DEFAULT = new BlockingBudget(Duration.ZERO, true);

    /** Reads the wait of the command {@code name}, in upper case, with its arguments. */
    static BlockingBudget of(String name, List<Object> values) {
        Object timeout = null;
        double unitMillis = 0;
        switch (name) {
            case "BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BZPOPMIN", "BZPOPMAX" -> {
                if (!values.isEmpty()) {
                    timeout = values.get(values.size() - 1);
                    unitMillis = 1_000;
                }
            }
            case "BLMPOP", "BZMPOP" -> {
                if (!values.isEmpty()) {
                    timeout = values.get(0);
                    unitMillis = 1_000;
                }
            }
            case "XREAD", "XREADGROUP" -> {
                timeout = streamBlockingTimeout(name, values);
                unitMillis = 1;
            }
            case "WAIT", "WAITAOF" -> {
                if (!values.isEmpty()) {
                    timeout = values.get(values.size() - 1);
                    unitMillis = 1;
                }
            }
            case "FLOW.CLAIM_DUE", "FLOW.SCHEDULE.FIRE_DUE" -> {
                timeout = namedBlockingTimeout(values);
                unitMillis = 1;
            }
            default -> {
                return NONE;
            }
        }
        Double amount = nonNegativeFiniteDouble(timeout);
        if (amount == null) {
            return NONE;
        }
        if (amount == 0) {
            return DISABLE_DEFAULT;
        }
        double nanoseconds = amount * unitMillis * 1_000_000d;
        if (!Double.isFinite(nanoseconds) || nanoseconds >= Long.MAX_VALUE) {
            return DISABLE_DEFAULT;
        }
        return new BlockingBudget(Duration.ofNanos((long) nanoseconds), false);
    }

    private static Object streamBlockingTimeout(String name, List<Object> values) {
        int index = 0;
        if ("XREADGROUP".equals(name)) {
            if (values.size() < 3 || !"GROUP".equalsIgnoreCase(argumentText(values.get(0)))) {
                return null;
            }
            index = 3;
        }
        while (index < values.size()) {
            String option = argumentText(values.get(index)).toUpperCase(Locale.ROOT);
            switch (option) {
                case "STREAMS" -> {
                    return null;
                }
                case "COUNT" -> index += 2;
                case "BLOCK" -> {
                    return index + 1 < values.size() ? values.get(index + 1) : null;
                }
                case "NOACK" -> {
                    if (!"XREADGROUP".equals(name)) {
                        return null;
                    }
                    index++;
                }
                default -> {
                    return null;
                }
            }
        }
        return null;
    }

    private static Object namedBlockingTimeout(List<Object> values) {
        for (int index = 0; index + 1 < values.size(); index++) {
            if ("BLOCK".equalsIgnoreCase(argumentText(values.get(index)))) {
                return values.get(index + 1);
            }
        }
        return null;
    }

    private static String argumentText(Object value) {
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return String.valueOf(value);
    }

    private static Double nonNegativeFiniteDouble(Object value) {
        if (value == null) {
            return null;
        }
        try {
            double parsed = Double.parseDouble(argumentText(value));
            return Double.isFinite(parsed) && parsed >= 0 ? parsed : null;
        } catch (NumberFormatException error) {
            return null;
        }
    }
}
