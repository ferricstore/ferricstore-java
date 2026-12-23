package com.ferricstore;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Hands claims back for workers, and reads what the server answers. */
final class FlowReleases {
    private static final int MAX_REASON_BYTES = 64;

    private FlowReleases() {}

    static void requireReason(String reason) {
        if (reason == null) {
            return;
        }
        if (reason.isEmpty()) {
            throw new IllegalArgumentException("release reason must not be empty");
        }
        if (reason.getBytes(StandardCharsets.UTF_8).length > MAX_REASON_BYTES) {
            throw new IllegalArgumentException(
                    "release reason must be at most " + MAX_REASON_BYTES + " bytes");
        }
    }

    /** Releases one claim; {@code false} when its lease is gone, which needs nothing more. */
    static boolean release(FerricStoreClient client, ClaimedItem claim, ReleaseOutcome outcome) {
        try {
            client.release(options(claim, outcome));
            return true;
        } catch (FerricStoreException failure) {
            if (leaseGone(failure)) {
                return false;
            }
            throw failure;
        }
    }

    static CompletableFuture<Object> releaseAsync(
            FerricStoreClient client, ClaimedItem claim, ReleaseOutcome outcome) {
        return client.releaseAsyncForWorker(options(claim, outcome))
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = AsyncFutures.unwrap(failure);
                            return leaseGone(cause)
                                    ? CompletableFuture.completedFuture(null)
                                    : CompletableFuture.failedFuture(cause);
                        });
    }

    /** Releases every claim it can; a failure does not keep the others from being released. */
    static Released releaseAll(
            FerricStoreClient client, List<ClaimedItem> claims, ReleaseOutcome outcome) {
        if (claims.size() > 1 && claims.stream().allMatch(claim -> claim.partitionKey() != null)) {
            return releaseTogether(client, claims, outcome);
        }
        int count = 0;
        RuntimeException first = null;
        for (ClaimedItem claim : claims) {
            try {
                if (release(client, claim, outcome)) {
                    count++;
                }
            } catch (RuntimeException failure) {
                first = first == null ? failure : first;
            }
        }
        return new Released(count, first);
    }

    static ReleaseManyResult parse(Object response, List<ClaimedItem> items) {
        if (acknowledged(response)) {
            return new ReleaseManyResult(items.size(), List.of());
        }
        if (!(response instanceof List<?> replies) || replies.size() != items.size()) {
            throw unexpected(response);
        }
        List<ReleaseItemFailure> failures = new ArrayList<>();
        for (int index = 0; index < replies.size(); index++) {
            Object reply = replies.get(index);
            if (!acknowledged(reply)) {
                failures.add(failure(items.get(index), reply));
            }
        }
        return new ReleaseManyResult(items.size() - failures.size(), failures);
    }

    private static Released releaseTogether(
            FerricStoreClient client, List<ClaimedItem> claims, ReleaseOutcome outcome) {
        ReleaseManyResult result;
        try {
            result =
                    client.releaseMany(
                            new ReleaseManyOptions(
                                    null, claims, runAt(outcome), outcome.reason(), 0, true));
        } catch (RuntimeException failure) {
            return new Released(0, failure);
        }
        RuntimeException first =
                result.failures().stream()
                        .filter(failure -> !leaseGone(new FerricStoreException(failure.message())))
                        .findFirst()
                        .map(FlowReleases::error)
                        .orElse(null);
        return new Released(result.released(), first);
    }

    private static ReleaseOptions options(ClaimedItem claim, ReleaseOutcome outcome) {
        return new ReleaseOptions(
                claim.id(),
                claim.leaseToken(),
                claim.fencingToken(),
                claim.partitionKey(),
                runAt(outcome),
                outcome.reason(),
                0);
    }

    private static long runAt(ReleaseOutcome outcome) {
        return outcome.runAtMs() == null ? 0 : outcome.runAtMs();
    }

    private static boolean leaseGone(Throwable failure) {
        if (!(failure instanceof FerricStoreException refusal)) {
            return false;
        }
        FerricStoreException mapped =
                FerricStoreErrors.typed(String.valueOf(refusal.getMessage()), refusal);
        return mapped instanceof StaleLeaseException
                || mapped instanceof FlowNotFoundException
                || mapped instanceof FlowWrongStateException;
    }

    private static RuntimeException error(ReleaseItemFailure failure) {
        return new FerricStoreException(
                "releasing " + failure.item().id() + ": " + failure.message());
    }

    private static boolean acknowledged(Object reply) {
        return (reply instanceof String || reply instanceof byte[])
                && "OK".equalsIgnoreCase(Resp.string(reply));
    }

    private static ReleaseItemFailure failure(ClaimedItem item, Object reply) {
        if (reply instanceof List<?> pair
                && pair.size() == 2
                && "error".equalsIgnoreCase(Resp.string(pair.get(0)))) {
            return new ReleaseItemFailure(item, Resp.string(pair.get(1)));
        }
        throw unexpected(reply);
    }

    private static FerricStoreException unexpected(Object reply) {
        return new FerricStoreException("FLOW.RELEASE_MANY returned an unexpected reply: " + reply);
    }

    /** How many claims were released, and the first failure that was not a lost lease. */
    record Released(int count, RuntimeException failure) {}
}
