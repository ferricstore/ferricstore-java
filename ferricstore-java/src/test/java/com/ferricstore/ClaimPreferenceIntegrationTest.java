package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.isHttpIntegration;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
final class ClaimPreferenceIntegrationTest {
    private final String type = "java-prefer-" + suffix();

    @Test
    void aClaimTakesWhatItPrefersFirst() {
        try (FerricStoreClient client = connect()) {
            createInPartitions(client, 100, "a", "b", "c", "d");
            ClaimDueOptions claim =
                    anywhere().preferPartitions(List.of(key("d"), key("c"))).build();

            List<String> order = new ArrayList<>();
            for (int index = 0; index < 4; index++) {
                order.addAll(taken(client.claimJobs(claim)));
            }

            assertEquals(List.of("d", "c", "a", "b"), order);
        }
    }

    @Test
    void noFlowIsPassedOverForOneDueAWindowLater() {
        try (FerricStoreClient client = connect()) {
            createInPartitions(client, 5_000, "old", "warm");
            ClaimDueOptions.Builder claim =
                    ClaimDueOptions.builder(type, "w")
                            .partitionKeys(List.of(key("old"), key("warm")))
                            .preferPartitions(List.of(key("warm")));

            assertEquals(
                    key("old"),
                    client.claimDue(claim.preferWindowMs(5_000).build()).get(0).partitionKey());

            createInPartitions(client, 5_000, "older", "warmer");
            claim.partitionKeys(List.of(key("older"), key("warmer")))
                    .preferPartitions(List.of(key("warmer")));
            assertEquals(
                    key("warmer"),
                    client.claimDue(claim.preferWindowMs(5_001).build()).get(0).partitionKey());
        }
    }

    @Test
    void whatAClaimDoesNotTakeFromItCannotPrefer() {
        try (FerricStoreClient client = connect()) {
            ClaimDueOptions claim =
                    ClaimDueOptions.builder(type, "w")
                            .partitionKeys(List.of("a"))
                            .preferPartitions(List.of("b"))
                            .build();

            for (Runnable attempt :
                    List.<Runnable>of(
                            () -> client.claimDue(claim),
                            () -> client.claimJobs(claim),
                            () -> client.reclaim(claim))) {
                FerricStoreException refusal =
                        assertThrows(FerricStoreException.class, attempt::run);
                assertTrue(refusal.getMessage().contains("prefer_partitions"), refusal::toString);
            }
        }
    }

    @Test
    void completeAndClaimPrefers() {
        try (FerricStoreClient client = connect()) {
            createInPartitions(client, 100, "a", "b", "c");
            List<ClaimedItem> held =
                    client.claimJobs(
                            ClaimDueOptions.builder(type, "w").partitionKey(key("a")).build());
            for (String next : List.of("c", "b")) {
                CompleteAndClaimResult result =
                        client.completeAndClaim(
                                CompleteAndClaimOptions.builder(
                                                anywhere()
                                                        .preferPartitions(List.of(key("c")))
                                                        .build())
                                        .complete(CompleteManyOptions.builder(held).build())
                                        .noFallback(!isHttpIntegration())
                                        .build());
                assertNull(result.completeError());
                assertNull(result.claimError());
                assertEquals(1, result.completed());
                held = result.claimed();
                assertEquals(List.of(next), taken(held));
            }
        }
    }

    @Test
    void aPushSubscriptionPrefers() {
        assumeFalse(isHttpIntegration(), "push delivery needs the native protocol");
        try (FerricStoreClient client = connect()) {
            createInPartitions(client, 100, "a", "b", "c");
            try (FlowPushSubscription subscription =
                    client.openPushSubscription(
                            PushSubscriptionOptions.builder(
                                            anywhere()
                                                    .preferPartitions(List.of(key("c"), key("b")))
                                                    .build())
                                    .initialCredits(1)
                                    .maxBatch(1)
                                    .build())) {
                assertEquals(List.of("c"), taken(subscription.nextBatch(Duration.ofSeconds(5))));
            }
        }
    }

    @Test
    void aWorkerPrefersWhatItHoldsNow() {
        try (FerricStoreClient client = connect()) {
            createInPartitions(client, 100, "a", "b", "c", "d");
            AtomicReference<List<String>> loaded = new AtomicReference<>(List.of(key("d")));
            List<String> seen = new ArrayList<>();
            QueueWorker worker =
                    new Queue(client, type, "queued")
                            .worker("w")
                            .partitionKey("ANY")
                            .preferPartitions(loaded::get);

            worker.runOnce(
                    job -> {
                        seen.add(job.partitionKey().substring(type.length() + 1));
                        loaded.set(List.of(key("b")));
                        return null;
                    });

            assertEquals(List.of("d", "b", "a", "c"), seen);
        }
    }

    /** Servers older than ferricstore2 0.2.12 refuse the option; none may claim without it. */
    private static FerricStoreClient connect() {
        assumeIntegration();
        FerricStoreClient client = connectJson();
        try {
            client.claimJobs(
                    ClaimDueOptions.builder("java-none-" + suffix(), "w")
                            .partitionKey("ANY")
                            .preferPartitions(List.of("p"))
                            .build());
        } catch (FerricStoreException refusal) {
            client.close();
            String message = String.valueOf(refusal.getMessage());
            if (!message.contains(isHttpIntegration() ? "syntax error" : "ferricstore2 0.2.12")) {
                throw refusal;
            }
            assumeTrue(false, "server cannot prefer partitions: " + message);
        }
        return client;
    }

    private ClaimDueOptions.Builder anywhere() {
        return ClaimDueOptions.builder(type, "w").partitionKey("ANY");
    }

    private String key(String name) {
        return type + "-" + name;
    }

    private List<String> taken(List<ClaimedItem> jobs) {
        return jobs.stream().map(job -> job.partitionKey().substring(type.length() + 1)).toList();
    }

    /** Creates one Flow in each partition, each due {@code apartMs} after the one before it. */
    private void createInPartitions(FerricStoreClient client, long apartMs, String... names) {
        long now = System.currentTimeMillis();
        for (int index = 0; index < names.length; index++) {
            client.create(
                    CreateOptions.builder(key(names[index]) + "-flow", type)
                            .state("queued")
                            .partitionKey(key(names[index]))
                            .payload(Map.of("n", index))
                            .runAtMs(now - apartMs * (names.length - index))
                            .build());
        }
    }
}
