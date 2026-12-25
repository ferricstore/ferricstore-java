package com.ferricstore;

import java.util.Locale;

/**
 * Chooses the exception for what a server refused; the SDK uses it itself and it has nothing for
 * you to call.
 *
 * <p>What you catch is one of these, all of them a {@link FerricStoreException}:
 *
 * <ul>
 *   <li>{@link StaleLeaseException}: your claim on a Flow is gone, stop working on it
 *   <li>{@link FlowNotFoundException}, {@link FlowAlreadyExistsException}, {@link
 *       FlowWrongStateException}: the Flow is not what you expected
 *   <li>{@link OverloadedException}: the server is busy, wait and try again
 *   <li>{@link LockHeldException}, {@link LockNotOwnedException}: someone else has the lock
 *   <li>{@link InvalidCommandException}: the command is wrong, sending it again does not help
 *   <li>{@link FlowQueryException}: a query has a mistake, with its place
 * </ul>
 *
 * <pre>{@code
 * try {
 *     client.lock("import:prices", "server-3", 60_000);
 * } catch (LockHeldException someoneElse) {
 *     System.out.println("another server imports the prices");
 * }
 * }</pre>
 */
public final class FerricStoreErrors {
    private FerricStoreErrors() {}

    static FerricStoreException map(NativeServerException answer) {
        if (answer.status() == NativeProtocol.STATUS_BUSY && !groupExists(answer.serverMessage())) {
            return new OverloadedException(answer.getMessage(), answer);
        }
        return typed(answer.serverMessage(), answer);
    }

    static FerricStoreException map(HttpCommandException answer) {
        boolean busy = "busy".equals(answer.errorCode()) || "overloaded".equals(answer.errorCode());
        if (busy && !groupExists(answer.getMessage())) {
            return new OverloadedException(answer.getMessage(), answer);
        }
        return typed(answer.getMessage(), answer);
    }

    /**
     * The type for what the server said, with {@code failure} as its cause; {@code failure} itself
     * when there is none. The words are those both servers send: a looser match would call the
     * refusal of an approval, a schedule or a cursor one of a Flow or its lease.
     */
    static FerricStoreException typed(String said, FerricStoreException failure) {
        String message = failure.getMessage();
        String lower = said.toLowerCase(Locale.ROOT);
        if (lower.contains("flow already exists")) {
            return new FlowAlreadyExistsException(message, failure);
        }
        if (lower.contains("flow not found")) {
            return new FlowNotFoundException(message, failure);
        }
        if (staleLease(lower)) {
            return new StaleLeaseException(message, failure);
        }
        if (lower.contains("flow wrong state") || lower.contains("flow state mismatch")) {
            return new FlowWrongStateException(message, failure);
        }
        if (lower.contains("lock is held by another owner")) {
            return new LockHeldException(message, failure);
        }
        if (lockNotOwned(lower)) {
            return new LockNotOwnedException(message, failure);
        }
        if (lower.startsWith("busy ") || lower.contains("overloaded")) {
            return new OverloadedException(message, failure);
        }
        if (lower.contains("syntax error") || lower.contains("wrong number of arguments")) {
            return new InvalidCommandException(message, failure);
        }
        return failure;
    }

    /** Whether this is the answer for a consumer group that is there already, not for a load. */
    private static boolean groupExists(String said) {
        return said.contains("BUSYGROUP");
    }

    private static boolean staleLease(String lower) {
        return lower.contains("stale flow lease")
                || lower.contains("stale lease")
                || lower.contains("flow lease token mismatch")
                || lower.contains("flow fencing token mismatch");
    }

    private static boolean lockNotOwned(String lower) {
        return lower.contains("not the lock owner")
                || lower.contains("not the current lock owner")
                || lower.contains("lock does not exist");
    }
}
