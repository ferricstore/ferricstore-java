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

    @Test
    void claimPrefersStatesPartitionBeforeStateAndPriorityFirst() {
        try (FerricStoreClient client = connect()) {
            long now = System.currentTimeMillis();
            String partA = key("part-a");
            String partB = key("part-b");
            // Create older "letter" and newer "draw" in partA and partB, plus one higher-priority
            // "letter" in partA to verify priority > partition > state > due-time.
            client.create(
                    CreateOptions.builder(key("a-urgent"), type)
                            .state("letter")
                            .partitionKey(partA)
                            .priority(2)
                            .runAtMs(now - 50)
                            .build());
            client.create(
                    CreateOptions.builder(key("a-letter"), type)
                            .state("letter")
                            .partitionKey(partA)
                            .runAtMs(now - 400)
                            .build());
            client.create(
                    CreateOptions.builder(key("a-draw"), type)
                            .state("draw")
                            .partitionKey(partA)
                            .runAtMs(now - 300)
                            .build());
            client.create(
                    CreateOptions.builder(key("b-letter"), type)
                            .state("letter")
                            .partitionKey(partB)
                            .runAtMs(now - 200)
                            .build());
            client.create(
                    CreateOptions.builder(key("b-draw"), type)
                            .state("draw")
                            .partitionKey(partB)
                            .runAtMs(now - 100)
                            .build());

            // Claim one at a time so multi-shard response concatenation order does not mask
            // selection order: priority first, then partB, then state "draw", then oldest due.
            ClaimDueOptions both =
                    ClaimDueOptions.builder(type, "artist-1")
                            .state(null)
                            .partitionKey("ANY")
                            .preferPartitions(List.of(partB))
                            .preferStates(List.of("draw"))
                            .includeState(true)
                            .limit(1)
                            .build();
            List<ClaimedItem> claimed = new ArrayList<>();
            for (int index = 0; index < 5; index++) {
                claimed.addAll(client.claimJobs(both));
            }
            assertEquals(
                    List.of(
                            key("a-urgent"),
                            key("b-draw"),
                            key("b-letter"),
                            key("a-draw"),
                            key("a-letter")),
                    claimed.stream().map(ClaimedItem::id).toList());
            assertEquals(
                    List.of("letter", "draw", "letter", "draw", "letter"),
                    claimed.stream().map(ClaimedItem::runState).toList());
        }
    }

    @Test
    void completeAndClaimPushAndWorkflowWorkerPreferStates() {
        try (FerricStoreClient client = connect()) {
            String stateType = "java-prefer-state-" + suffix();
            String part = stateType + "-p";
            long now = System.currentTimeMillis();

            // WorkflowWorker preferring "draw" handles "draw" before older "letter".
            client.create(
                    CreateOptions.builder(stateType + "-1", stateType)
                            .state("letter")
                            .partitionKey(part)
                            .runAtMs(now - 200)
                            .build());
            client.create(
                    CreateOptions.builder(stateType + "-2", stateType)
                            .state("draw")
                            .partitionKey(part)
                            .runAtMs(now - 100)
                            .build());

            List<String> handledOrder = new ArrayList<>();
            Workflow wf =
                    new WorkflowClient(client)
                            .workflow(stateType, "letter")
                            .state(
                                    "letter",
                                    ctx -> {
                                        handledOrder.add("letter:" + ctx.id());
                                        return Outcomes.complete("done");
                                    })
                            .state(
                                    "draw",
                                    ctx -> {
                                        handledOrder.add("draw:" + ctx.id());
                                        return Outcomes.complete("done");
                                    });
            assertEquals(
                    2,
                    wf.worker("artist-1", List.of("letter", "draw"))
                            .partitionKey(part)
                            .preferStates(List.of("draw"))
                            .batchSize(2)
                            .runOnce());
            assertEquals(
                    List.of("draw:" + stateType + "-2", "letter:" + stateType + "-1"),
                    handledOrder);

            // completeAndClaim with preferStates.
            String ccType = "java-prefer-state-cc-" + suffix();
            client.create(
                    CreateOptions.builder(ccType + "-seed", ccType)
                            .state("seed")
                            .partitionKey(part)
                            .runAtMs(now - 300)
                            .build());
            client.create(
                    CreateOptions.builder(ccType + "-letter", ccType)
                            .state("letter")
                            .partitionKey(part)
                            .runAtMs(now - 200)
                            .build());
            client.create(
                    CreateOptions.builder(ccType + "-draw", ccType)
                            .state("draw")
                            .partitionKey(part)
                            .runAtMs(now - 100)
                            .build());
            List<ClaimedItem> seed =
                    client.claimJobs(
                            ClaimDueOptions.builder(ccType, "artist-cc")
                                    .state("seed")
                                    .partitionKey(part)
                                    .build());
            CompleteAndClaimResult fused =
                    client.completeAndClaim(
                            CompleteAndClaimOptions.builder(
                                            ClaimDueOptions.builder(ccType, "artist-cc")
                                                    .state(null)
                                                    .partitionKey(part)
                                                    .preferStates(List.of("draw"))
                                                    .includeState(true)
                                                    .limit(2)
                                                    .build())
                                    .complete(CompleteManyOptions.builder(seed).build())
                                    .noFallback(!isHttpIntegration())
                                    .build());
            assertNull(fused.completeError());
            assertNull(fused.claimError());
            assertEquals(
                    List.of(ccType + "-draw", ccType + "-letter"),
                    fused.claimed().stream().map(ClaimedItem::id).toList());

            if (!isHttpIntegration()) {
                String pushType = "java-prefer-state-push-" + suffix();
                client.create(
                        CreateOptions.builder(pushType + "-letter", pushType)
                                .state("letter")
                                .partitionKey(part)
                                .runAtMs(now - 200)
                                .build());
                client.create(
                        CreateOptions.builder(pushType + "-draw", pushType)
                                .state("draw")
                                .partitionKey(part)
                                .runAtMs(now - 100)
                                .build());
                try (FlowPushSubscription sub =
                        client.openPushSubscription(
                                PushSubscriptionOptions.builder(
                                                ClaimDueOptions.builder(pushType, "artist-push")
                                                        .state(null)
                                                        .partitionKey(part)
                                                        .preferStates(List.of("draw"))
                                                        .includeState(true)
                                                        .build())
                                        .initialCredits(1)
                                        .maxBatch(1)
                                        .build())) {
                    List<ClaimedItem> batch = sub.nextBatch(Duration.ofSeconds(5));
                    assertEquals(
                            List.of(pushType + "-draw"),
                            batch.stream().map(ClaimedItem::id).toList());
                }
            }
        }
    }

    private static FerricStoreClient connect() {
        assumeIntegration();
        return connectJson();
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
