package com.ferricstore;

import java.util.List;
import java.util.Map;

/**
 * A value of an outcome that a worker has encoded already. The codec is asked before the outcome is
 * sent, so a value it refuses ends the Flow as failed and does not end the worker.
 */
record Encoded(byte[] bytes) {
    /** The value's bytes, encoded now unless a worker did it before. */
    static byte[] of(Codec codec, Object value) {
        return value instanceof Encoded encoded ? encoded.bytes() : codec.encode(value);
    }

    /**
     * Gives the outcome with its values encoded. What cannot be stored, and an outcome that is
     * missing, becomes a failure that says why: the work was done, and doing it again would end the
     * same way.
     */
    static Outcome outcome(Codec codec, Outcome outcome) {
        if (outcome == null) {
            return new FailOutcome(
                    problem(codec, "the handler returned null and not an Outcome", null),
                    null,
                    null);
        }
        try {
            return encoded(codec, outcome);
        } catch (RuntimeException refused) {
            String message = "the handler's outcome cannot be stored: " + refused.getMessage();
            return new FailOutcome(problem(codec, message, refused), null, null);
        }
    }

    /** What a Flow keeps of an exception that its handler threw. */
    static Object error(Codec codec, Throwable thrown) {
        return problem(codec, String.valueOf(thrown.getMessage()), thrown);
    }

    /**
     * Whether a transport refused the outcome locally because its frame exceeds the server limit.
     */
    static boolean isUnstorable(Throwable failure) {
        Throwable unwrapped = AsyncFutures.unwrap(failure);
        return unwrapped instanceof NativeProtocolException protocol
                && protocol.delivery() == RequestDelivery.NOT_SENT
                && protocol.isFrameTooLarge();
    }

    /** Turns a locally refused oversized outcome into a compact failure for that Flow only. */
    static FailOutcome failUnstorable(Codec codec, Throwable refused) {
        Throwable unwrapped = AsyncFutures.unwrap(refused);
        String message = "the handler's outcome cannot be stored: " + unwrapped.getMessage();
        return new FailOutcome(problem(codec, message, unwrapped), null, null);
    }

    private static Outcome encoded(Codec codec, Outcome outcome) {
        if (outcome instanceof CompleteOutcome complete) {
            return new CompleteOutcome(
                    value(codec, complete.result()),
                    value(codec, complete.payload()),
                    complete.ttlMs());
        }
        if (outcome instanceof RetryOutcome retry) {
            return new RetryOutcome(
                    value(codec, retry.error()), value(codec, retry.payload()), retry.runAtMs());
        }
        if (outcome instanceof FailOutcome fail) {
            return new FailOutcome(
                    value(codec, fail.error()), value(codec, fail.payload()), fail.ttlMs());
        }
        if (outcome instanceof TransitionOutcome move) {
            return new TransitionOutcome(
                    move.toState(), value(codec, move.payload()), move.runAtMs(), move.priority());
        }
        if (outcome instanceof WaitForChildrenOutcome wait) {
            return wait.withEncoded(
                    wait.children().stream().map(child -> encoded(codec, child)).toList(),
                    encodedValues(codec, wait.values()));
        }
        return outcome;
    }

    private static ChildSpec encoded(Codec codec, ChildSpec child) {
        return new ChildSpec(
                child.id(),
                child.type(),
                value(codec, child.payload()),
                child.partitionKey(),
                encodedValues(codec, child.values()),
                child.valueRefs(),
                child.maxActiveMs());
    }

    private static Map<String, Object> encodedValues(Codec codec, Map<String, ?> values) {
        if (values.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> encoded = new java.util.LinkedHashMap<>();
        values.forEach((name, value) -> encoded.put(name, value(codec, value)));
        return encoded;
    }

    private static Object value(Codec codec, Object value) {
        return value == null ? null : new Encoded(of(codec, value));
    }

    private static Encoded problem(Codec codec, String message, Throwable cause) {
        Map<String, String> problem =
                cause == null
                        ? Map.of("message", message)
                        : Map.of("message", message, "type", cause.getClass().getName());
        for (Object form : List.of(problem, message)) {
            try {
                return new Encoded(codec.encode(form));
            } catch (RuntimeException ignored) {
                // A codec for one kind of value: try the plain text, then leave the codec out.
            }
        }
        return new Encoded(PlainText.encode(problem));
    }
}
