package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.isHttpIntegration;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

final class FlowPushAndCompactCodecsIntegrationTest {
    @Test
    void compactCodecsCompleteAndClaimAndPushWorkAgainstLiveServer() {
        assumeIntegration();
        assumeFalse(isHttpIntegration(), "native TCP integration only");

        String tag = suffix();
        String type = "java-w9-parity-" + tag;
        String partition = "p-" + tag;

        try (FerricStoreClient client = connectJson()) {
            List<CreateItem> items = new ArrayList<>();
            for (int index = 0; index < 4; index++) {
                items.add(
                        new CreateItem(
                                "flow-" + tag + "-" + index, Map.of("seq", index), partition));
            }
            client.createMany(
                    CreateManyOptions.builder(type, items)
                            .partitionKey(partition)
                            .state("queued")
                            .build());

            // FLOW.GET exercises direct opcode 0x0202 and flow_record_v1 (0x84) when negotiated.
            FlowRecord loaded = client.get("flow-" + tag + "-0", partition);
            assertNotNull(loaded);
            assertEquals("flow-" + tag + "-0", loaded.id());
            assertEquals(type, loaded.type());
            assertEquals("queued", loaded.state());
            assertEquals(partition, loaded.partitionKey());
            Object loadedPayload =
                    loaded.payload() != null
                            ? loaded.payload()
                            : client.valueMGet(List.of(loaded.payloadRef())).get(0);
            assertEquals(Map.of("seq", 0), loadedPayload);

            // FLOW.QUERY exercises flow_query_result_v1 (0xA0) with polling for Elixir projection
            // lag.
            List<FlowRecord> queried =
                    FlowQueryAwait.until(
                            () -> client.list(type, "queued", partition, 10),
                            records -> records.size() == 4,
                            5_000L);
            assertEquals(4, queried.size());

            // FLOW.VALUE.MGET exercises compact 0x9D request encoding.
            Map<String, Object> valuePut =
                    client.valuePut(
                            Map.of("tag", tag), "meta", "flow-" + tag + "-0", partition, null);
            String ref = Resp.string(valuePut.get("ref"));
            assertNotNull(ref);
            List<Object> values = client.valueMGet(List.of(ref), 65_536L);
            assertEquals(List.of(Map.of("tag", tag)), values);

            // COMPLETE_AND_CLAIM works both fused (ferricstore2) and via fallback (Elixir).
            List<ClaimedItem> firstBatch =
                    client.claimJobs(
                            ClaimDueOptions.builder(type, "cc-worker")
                                    .state("queued")
                                    .partitionKey(partition)
                                    .limit(2)
                                    .build());
            assertEquals(2, firstBatch.size());

            CompleteAndClaimResult fusedOrFallback =
                    client.completeAndClaim(
                            CompleteAndClaimOptions.builder(
                                            ClaimDueOptions.builder(type, "cc-worker")
                                                    .state("queued")
                                                    .partitionKey(partition)
                                                    .limit(2)
                                                    .build())
                                    .complete(
                                            CompleteManyOptions.builder(firstBatch)
                                                    .partitionKey(partition)
                                                    .independent(true)
                                                    .returnOkOnSuccess(true)
                                                    .build())
                                    .build());
            assertFalse(fusedOrFallback.hasError());
            assertEquals(2, fusedOrFallback.completed());
            assertEquals(2, fusedOrFallback.claimed().size());

            // Finish remaining 2 jobs.
            client.completeMany(
                    CompleteManyOptions.builder(fusedOrFallback.claimed())
                            .partitionKey(partition)
                            .independent(true)
                            .returnOkOnSuccess(true)
                            .build());

            // Push delivery: runs live when advertised (ferricstore2), or refuses locally on
            // Elixir.
            String pushType = "java-push-" + tag;
            PushSubscriptionOptions pushOptions =
                    PushSubscriptionOptions.builder(
                                    ClaimDueOptions.builder(pushType, "push-worker")
                                            .state("queued")
                                            .partitionKey(partition)
                                            .build())
                            .initialCredits(2)
                            .maxBatch(2)
                            .build();
            if (client.commandExecutor() instanceof NativeExecutor nativeExecutor
                    && nativeExecutor.supportsPushDelivery()) {
                try (FlowPushSubscription sub = client.openPushSubscription(pushOptions)) {
                    List<CreateItem> pushItems =
                            List.of(
                                    new CreateItem("p-" + tag + "-1", Map.of("n", 1), partition),
                                    new CreateItem("p-" + tag + "-2", Map.of("n", 2), partition),
                                    new CreateItem("p-" + tag + "-3", Map.of("n", 3), partition));
                    client.createMany(
                            CreateManyOptions.builder(pushType, pushItems)
                                    .partitionKey(partition)
                                    .state("queued")
                                    .build());

                    Set<String> seen = new HashSet<>();
                    while (seen.size() < 2) {
                        List<ClaimedItem> batch = sub.nextBatch(Duration.ofSeconds(5));
                        assertNotNull(batch);
                        batch.forEach(item -> seen.add(item.id()));
                        client.completeMany(
                                CompleteManyOptions.builder(batch)
                                        .partitionKey(partition)
                                        .independent(true)
                                        .returnOkOnSuccess(true)
                                        .build());
                    }
                    sub.grantCredits(2);
                    while (seen.size() < 3) {
                        List<ClaimedItem> batch = sub.nextBatch(Duration.ofSeconds(5));
                        assertNotNull(batch);
                        batch.forEach(item -> seen.add(item.id()));
                        client.completeMany(
                                CompleteManyOptions.builder(batch)
                                        .partitionKey(partition)
                                        .independent(true)
                                        .returnOkOnSuccess(true)
                                        .build());
                    }
                    assertEquals(3, seen.size());
                }
            } else {
                assertThrows(
                        FlowPushUnsupportedException.class,
                        () -> client.openPushSubscription(pushOptions));
            }
        }
    }
}
