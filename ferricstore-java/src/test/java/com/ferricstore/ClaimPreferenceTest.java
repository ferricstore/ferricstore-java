package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

final class ClaimPreferenceTest {
    private static final List<Object> PREFERENCE =
            List.of("PREFER_PARTITIONS", 2, "m-b", "m-a", "PREFER_WINDOW_MS", 5_000L);

    private final List<List<Object>> sent = new ArrayList<>();
    private final FerricStoreClient client =
            FerricStoreClient.fromExecutor(
                    command -> {
                        sent.add(List.copyOf(command));
                        return List.of();
                    });

    @Test
    void everyClaimNamesWhatItPrefers() {
        List<BiConsumer<FerricStoreClient, ClaimDueOptions>> claims =
                List.of(
                        FerricStoreClient::claimDue,
                        FerricStoreClient::claimJobs,
                        FerricStoreClient::reclaim,
                        FerricStoreClient::reclaimJobs,
                        (target, claim) ->
                                target.completeAndClaim(
                                        CompleteAndClaimOptions.builder(claim).build()));
        for (BiConsumer<FerricStoreClient, ClaimDueOptions> claim : claims) {
            sent.clear();
            claim.accept(
                    client,
                    anywhere()
                            .preferPartitions(List.of("m-b", "m-a"))
                            .preferWindowMs(5_000)
                            .build());
            assertEquals(1, sent.size());
            assertEquals(PREFERENCE, preference(sent.get(0)));

            sent.clear();
            claim.accept(client, anywhere().preferPartitions(List.of("m-b")).build());
            assertEquals(List.of("PREFER_PARTITIONS", 1, "m-b"), preference(sent.get(0)));
        }
    }

    @Test
    void aClaimThatPrefersNothingSaysNothing() {
        client.claimDue(anywhere().build());
        client.claimDue(anywhere().preferPartitions(List.of()).preferWindowMs(5_000).build());
        client.reclaim(anywhere().preferPartitions(List.of()).preferWindowMs(5_000).build());

        for (List<Object> command : sent) {
            assertFalse(command.contains("PREFER_PARTITIONS"));
            assertFalse(command.contains("PREFER_WINDOW_MS"));
        }
    }

    @Test
    void anImpossiblePreferenceIsRefused() {
        assertRefused("preferPartitions", () -> anywhere().preferPartitions(List.of("a", "")));
        assertRefused("preferWindowMs", () -> anywhere().preferWindowMs(0));
        QueueWorker queue = new Queue(client, "gen", "queued").worker("w");
        assertRefused("preferPartitions", () -> queue.preferPartitions(List.of("")));
        assertRefused("preferWindowMs", () -> queue.preferWindowMs(-1));
        assertRefused("partitionKey", () -> queue.partitionKey(" "));
        WorkflowWorker workflow = workflow().worker("w", List.of("created"));
        assertRefused("preferPartitions", () -> workflow.preferPartitions(List.of("")));
        assertRefused("preferWindowMs", () -> workflow.preferWindowMs(0));
    }

    @Test
    void theEarlierConstructorPrefersNothing() {
        ClaimDueOptions claim =
                new ClaimDueOptions(
                        "gen", "queued", null, "w", "ANY", null, 30_000, 1, 0, null, null, null,
                        null, null, null, null, null, false, false, false, null, null);
        assertEquals(anywhere().build(), claim);
        assertEquals(List.of(), claim.preferPartitions());
    }

    @Test
    void aCompactClaimEndsWithItsPreference() throws IOException {
        ClaimDueOptions.Builder claim = anywhere().jobOnly(true);
        byte[] plain = NativeCompactFlowRequestCodec.encodeClaimDue(claim.build(), 30_000, 1);
        int mode = plain.length - 1 - Integer.BYTES - "ANY".length();
        assertEquals(1, plain[mode]);

        claim.preferPartitions(List.of("m-b", "m-a"));
        plain[mode] = (byte) 0x81;
        assertArrayEquals(
                withPreference(plain, -1),
                NativeCompactFlowRequestCodec.encodeClaimDue(claim.build(), 30_000, 1));
        claim.preferWindowMs(5_000);
        assertArrayEquals(
                withPreference(plain, 5_000),
                NativeCompactFlowRequestCodec.encodeClaimDue(claim.build(), 30_000, 1));
    }

    private static byte[] withPreference(byte[] claim, long windowMs) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.write(claim);
            out.writeLong(windowMs);
            out.writeInt(2);
            for (String partition : List.of("m-b", "m-a")) {
                out.writeInt(partition.length());
                out.write(partition.getBytes(StandardCharsets.UTF_8));
            }
        }
        return bytes.toByteArray();
    }

    @Test
    void queueWorkersAskWhatToPreferBeforeEachClaim() {
        AtomicReference<List<String>> loaded = new AtomicReference<>(List.of("m-a"));
        QueueWorker worker =
                new Queue(client, "gen", "queued")
                        .worker("w")
                        .partitionKey("ANY")
                        .preferPartitions(loaded::get)
                        .preferWindowMs(5_000)
                        .batchSize(4)
                        .concurrency(2)
                        .virtualThreads()
                        .executor(ForkJoinPool.commonPool());

        for (List<String> next : Arrays.asList(List.of("m-b"), List.<String>of(), null)) {
            worker.runOnce(job -> null);
            loaded.set(next);
        }
        worker.runOnce(job -> null);

        assertEquals(
                List.of(
                        List.of("PREFER_PARTITIONS", 1, "m-a", "PREFER_WINDOW_MS", 5_000L),
                        List.of("PREFER_PARTITIONS", 1, "m-b", "PREFER_WINDOW_MS", 5_000L),
                        List.of(),
                        List.of()),
                sent.stream().map(ClaimPreferenceTest::preference).toList());
        assertTrue(
                sent.stream()
                        .allMatch(call -> "ANY".equals(call.get(call.indexOf("PARTITION") + 1))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void workflowWorkersPreferInEveryState(boolean async)
            throws InterruptedException, ExecutionException, TimeoutException {
        List<String> partitions = new ArrayList<>(List.of("m-b", "m-a"));
        WorkflowWorker worker =
                workflow()
                        .worker("w", List.of("created", "paid"))
                        .preferPartitions(partitions)
                        .preferWindowMs(5_000)
                        .partitionKey("ANY")
                        .leaseMs(1_000)
                        .reclaimExpired(false)
                        .batchSize(4)
                        .concurrency(2)
                        .virtualThreads()
                        .executor(ForkJoinPool.commonPool());
        partitions.clear();

        if (async) {
            assertEquals(
                    0, worker.runOnceAsync(ForkJoinPool.commonPool()).get(5, TimeUnit.SECONDS));
        } else {
            assertEquals(0, worker.runOnce());
        }

        assertEquals(
                List.of(PREFERENCE, PREFERENCE),
                sent.stream().map(ClaimPreferenceTest::preference).toList());
    }

    @Test
    void aFailedQuestionFailsThePoll() {
        IllegalStateException failure = new IllegalStateException("no model");
        WorkflowWorker worker =
                workflow()
                        .worker("w", List.of("created"))
                        .preferPartitions(
                                () -> {
                                    throw failure;
                                });

        assertEquals(failure, assertThrows(IllegalStateException.class, worker::runOnce));
        CompletableFuture<Integer> poll = worker.runOnceAsync(ForkJoinPool.commonPool());
        ExecutionException error =
                assertThrows(ExecutionException.class, () -> poll.get(5, TimeUnit.SECONDS));
        assertEquals(failure, error.getCause());
        assertEquals(List.of(), sent);
    }

    private static ClaimDueOptions.Builder anywhere() {
        return ClaimDueOptions.builder("gen", "w").partitionKey("ANY");
    }

    private Workflow workflow() {
        return new Workflow(client, "order", "created")
                .state("created", context -> Outcomes.complete(null))
                .state("paid", context -> Outcomes.complete(null));
    }

    private static List<Object> preference(List<Object> command) {
        int start = command.indexOf("PREFER_PARTITIONS");
        return start < 0 ? List.of() : command.subList(start, command.size());
    }

    private static void assertRefused(String field, Supplier<?> attempt) {
        IllegalArgumentException refusal =
                assertThrows(IllegalArgumentException.class, attempt::get);
        assertTrue(refusal.getMessage().contains(field), refusal.getMessage());
    }
}
