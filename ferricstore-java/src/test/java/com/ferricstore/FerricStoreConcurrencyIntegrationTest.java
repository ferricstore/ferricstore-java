package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.connectRaw;
import static com.ferricstore.IntegrationTestEnvironment.isHttpIntegration;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class FerricStoreConcurrencyIntegrationTest {
    private static final int CONCURRENCY = 32;
    private static final int HTTP_BLOCKERS = 16;
    private static final int ASYNC_OPERATIONS = 256;
    private static final int OPERATIONS = 1_024;

    @Test
    void asyncSharedClientNeedsNoWaitingThreadPerRequest() throws Exception {
        assumeIntegration();

        String testId = suffix();
        String type = "java-sdk-async-" + testId;
        String partition = "java-sdk:async:" + testId;
        try (FerricStoreClient client = connectRaw()) {
            List<CompletableFuture<Object>> creates = new ArrayList<>(ASYNC_OPERATIONS);
            for (int operation = 0; operation < ASYNC_OPERATIONS; operation++) {
                String flowId = "async-" + testId + '-' + operation;
                creates.add(
                        client.commandAsync(
                                "FLOW.CREATE",
                                flowId,
                                "TYPE",
                                type,
                                "STATE",
                                "queued",
                                "PARTITION",
                                partition,
                                "PAYLOAD",
                                bytes("payload-" + testId + '-' + operation)));
            }
            CompletableFuture.allOf(creates.toArray(CompletableFuture[]::new))
                    .get(30, TimeUnit.SECONDS);

            List<CompletableFuture<Object>> reads = new ArrayList<>(ASYNC_OPERATIONS);
            for (int operation = 0; operation < ASYNC_OPERATIONS; operation++) {
                String flowId = "async-" + testId + '-' + operation;
                reads.add(client.commandAsync("FLOW.GET", flowId, "PARTITION", partition));
            }
            CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new))
                    .get(30, TimeUnit.SECONDS);
            for (int operation = 0; operation < ASYNC_OPERATIONS; operation++) {
                FlowRecord record =
                        Resp.optionalRecord(reads.get(operation).join(), client.codec());
                assertNotNull(record);
                assertEquals("async-" + testId + '-' + operation, record.id());
                assertEquals("queued", record.state());
            }
        }
    }

    @Test
    void oneSharedClientCorrelatesConcurrentResponsesAndPreservesAtomicClaims() throws Exception {
        assumeIntegration();

        String testId = suffix();
        String type = "java-sdk-concurrency-" + testId;
        String partition = "java-sdk:concurrency:" + testId;
        ExecutorService callers = Executors.newFixedThreadPool(CONCURRENCY);
        CountDownLatch ready = new CountDownLatch(CONCURRENCY);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maximumActive = new AtomicInteger();

        try (FerricStoreClient client = connectJson()) {
            List<CreateItem> batch = new ArrayList<>(256);
            for (int operation = 0; operation < OPERATIONS; operation++) {
                batch.add(
                        new CreateItem("flow-" + testId + '-' + operation, Map.of("n", operation)));
                if (batch.size() == 256 || operation == OPERATIONS - 1) {
                    client.createMany(
                            CreateManyOptions.builder(type, batch)
                                    .partitionKey(partition)
                                    .state("queued")
                                    .build());
                    batch.clear();
                }
            }

            List<Future<String>> results = new ArrayList<>(OPERATIONS);
            for (int operation = 0; operation < OPERATIONS; operation++) {
                int id = operation;
                results.add(
                        callers.submit(
                                () -> {
                                    ready.countDown();
                                    if (!start.await(10, TimeUnit.SECONDS)) {
                                        throw new AssertionError("concurrent start gate timed out");
                                    }
                                    int current = active.incrementAndGet();
                                    maximumActive.accumulateAndGet(current, Math::max);
                                    try {
                                        String expectedId = "flow-" + testId + '-' + id;
                                        FlowRecord fetched = client.get(expectedId, partition);
                                        assertNotNull(fetched);
                                        assertEquals(expectedId, fetched.id());
                                        List<ClaimedItem> claimed =
                                                client.claimJobs(
                                                        ClaimDueOptions.builder(
                                                                        type,
                                                                        "worker-" + testId + '-'
                                                                                + id)
                                                                .state("queued")
                                                                .partitionKey(partition)
                                                                .limit(1)
                                                                .leaseMs(60_000)
                                                                .build());
                                        assertEquals(1, claimed.size());
                                        return claimed.get(0).id();
                                    } finally {
                                        active.decrementAndGet();
                                    }
                                }));
            }

            assertTrue(
                    ready.await(10, TimeUnit.SECONDS), "concurrent callers did not become ready");
            start.countDown();

            Set<String> claimedIds = new HashSet<>(OPERATIONS);
            for (Future<String> result : results) {
                claimedIds.add(result.get(60, TimeUnit.SECONDS));
            }

            assertTrue(maximumActive.get() > 1, "requests never overlapped at the shared client");
            assertEquals(OPERATIONS, claimedIds.size());
        } finally {
            callers.shutdownNow();
            assertTrue(callers.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void httpSharedClientRunsRequestsConcurrentlyAtTheServer() throws Exception {
        assumeIntegration();
        assumeTrue(isHttpIntegration(), "server-side HTTP concurrency test");

        String testId = suffix();
        List<String> types = new ArrayList<>(HTTP_BLOCKERS);
        for (int index = 0; index < HTTP_BLOCKERS; index++) {
            types.add("java-sdk-http-block-" + testId + '-' + index);
        }
        ExecutorService callers = Executors.newFixedThreadPool(HTTP_BLOCKERS);
        CountDownLatch ready = new CountDownLatch(HTTP_BLOCKERS);
        CountDownLatch start = new CountDownLatch(1);

        try (FerricStoreClient shared = connectJson();
                FerricStoreClient observer = connectJson()) {
            List<Future<List<ClaimedItem>>> blocked = new ArrayList<>(HTTP_BLOCKERS);
            for (int index = 0; index < HTTP_BLOCKERS; index++) {
                String flowType = types.get(index);
                String worker = "http-blocker-" + testId + '-' + index;
                blocked.add(
                        callers.submit(
                                () -> {
                                    ready.countDown();
                                    if (!start.await(10, TimeUnit.SECONDS)) {
                                        throw new AssertionError("concurrent start gate timed out");
                                    }
                                    return shared.claimJobs(
                                            ClaimDueOptions.builder(flowType, worker)
                                                    .state("queued")
                                                    .limit(1)
                                                    .blockMs(10_000)
                                                    .build());
                                }));
            }

            assertTrue(ready.await(10, TimeUnit.SECONDS), "HTTP callers did not become ready");
            start.countDown();
            Thread.sleep(300);
            for (Future<List<ClaimedItem>> waiter : blocked) {
                assertFalse(waiter.isDone(), "blocking HTTP claim completed before work existed");
            }

            // Release in reverse order so a serialized client stalls behind blocker 0's 10s wait.
            for (int index = HTTP_BLOCKERS - 1; index >= 1; index--) {
                String flowId = "release-" + testId + '-' + index;
                observer.create(
                        CreateOptions.builder(flowId, types.get(index)).state("queued").build());
                List<ClaimedItem> claimed = blocked.get(index).get(4, TimeUnit.SECONDS);
                assertEquals(1, claimed.size());
                assertEquals(flowId, claimed.get(0).id());
            }
            assertFalse(blocked.get(0).isDone(), "first blocker completed before its Flow existed");

            String firstFlowId = "release-" + testId + "-0";
            observer.create(
                    CreateOptions.builder(firstFlowId, types.get(0)).state("queued").build());
            List<ClaimedItem> firstClaimed = blocked.get(0).get(4, TimeUnit.SECONDS);
            assertEquals(1, firstClaimed.size());
            assertEquals(firstFlowId, firstClaimed.get(0).id());
        } finally {
            callers.shutdownNow();
            assertTrue(callers.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void nativeBlockedLaneDoesNotStallAnIndependentLaneOnTheSameConnection() throws Exception {
        assumeIntegration();
        assumeFalse(isHttpIntegration(), "native lane behavior does not apply to HTTP");

        String testId = suffix();
        String blockedType = "java-sdk-native-block-" + testId;
        String blockedWorker = "worker-block-" + testId;
        String independentFlowId = flowIdOnDifferentLane(blockedWorker, testId);
        ExecutorService callers = Executors.newFixedThreadPool(2);

        try (FerricStoreClient shared = connectJson();
                FerricStoreClient observer = connectJson()) {
            Future<List<ClaimedItem>> blocked =
                    callers.submit(
                            () ->
                                    shared.claimJobs(
                                            ClaimDueOptions.builder(blockedType, blockedWorker)
                                                    .state("queued")
                                                    .limit(1)
                                                    .blockMs(10_000)
                                                    .build()));

            Thread.sleep(200);
            Future<FlowRecord> independent =
                    callers.submit(
                            () -> {
                                shared.create(
                                        CreateOptions.builder(
                                                        independentFlowId,
                                                        "java-sdk-independent-" + testId)
                                                .state("queued")
                                                .build());
                                return shared.get(independentFlowId, null);
                            });

            FlowRecord record = independent.get(2, TimeUnit.SECONDS);
            assertNotNull(record);
            assertEquals(independentFlowId, record.id());
            assertFalse(blocked.isDone(), "blocking lane completed before it was released");

            String releaseId = "release-" + testId;
            observer.create(CreateOptions.builder(releaseId, blockedType).state("queued").build());
            List<ClaimedItem> response = blocked.get(5, TimeUnit.SECONDS);
            assertEquals(1, response.size());
            assertEquals(releaseId, response.get(0).id());
        } finally {
            callers.shutdownNow();
            assertTrue(callers.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private static String flowIdOnDifferentLane(String blockedRoute, String testId) {
        int blockedLane = lane(blockedRoute);
        for (int candidate = 0; candidate < 1_000; candidate++) {
            String flowId = "java-sdk:concurrency:independent:" + testId + ':' + candidate;
            if (lane(flowId) != blockedLane) {
                return flowId;
            }
        }
        throw new AssertionError("could not construct a Flow ID on a different native lane");
    }

    private static int lane(String routeKey) {
        return 1 + Math.floorMod(routeKey.hashCode(), 32);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
