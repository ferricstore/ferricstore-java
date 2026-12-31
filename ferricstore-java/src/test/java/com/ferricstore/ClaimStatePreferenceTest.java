package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

final class ClaimStatePreferenceTest {
    @Test
    void validatesPreferStatesRulesAndProductBounds() {
        List<String> sixteenStates = IntStream.range(0, 16).mapToObj(i -> "s" + i).toList();
        List<String> seventeenStates = IntStream.range(0, 17).mapToObj(i -> "s" + i).toList();
        List<String> sixteenPartitions = IntStream.range(0, 16).mapToObj(i -> "p" + i).toList();
        List<String> fourStates = List.of("s0", "s1", "s2", "s3");
        List<String> fiveStates = List.of("s0", "s1", "s2", "s3", "s4");

        // 16 states alone is allowed.
        ClaimDueOptions valid16 =
                ClaimDueOptions.builder("page", "w")
                        .state(null)
                        .preferStates(sixteenStates)
                        .build();
        assertEquals(sixteenStates, valid16.preferStates());

        // 16 partitions * 4 states = 64 is allowed.
        ClaimDueOptions valid64 =
                ClaimDueOptions.builder("page", "w")
                        .state(null)
                        .partitionKey("ANY")
                        .preferPartitions(sixteenPartitions)
                        .preferStates(fourStates)
                        .build();
        assertEquals(16, valid64.preferPartitions().size());
        assertEquals(4, valid64.preferStates().size());

        // > 16 states refused.
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClaimDueOptions.builder("page", "w")
                                .state(null)
                                .preferStates(seventeenStates));

        // Product > 64 refused (16 * 5 = 80, 9 * 8 = 72).
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClaimDueOptions.builder("page", "w")
                                .state(null)
                                .partitionKey("ANY")
                                .preferPartitions(sixteenPartitions)
                                .preferStates(fiveStates)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClaimDueOptions.builder("page", "w")
                                .state(null)
                                .partitionKey("ANY")
                                .preferPartitions(sixteenPartitions.subList(0, 9))
                                .preferStates(sixteenStates.subList(0, 8))
                                .build());

        // Empty / blank / duplicate / reserved ("running", "any") refused.
        assertThrows(
                IllegalArgumentException.class,
                () -> ClaimDueOptions.builder("page", "w").state(null).preferStates(List.of("")));
        assertThrows(
                IllegalArgumentException.class,
                () -> ClaimDueOptions.builder("page", "w").state(null).preferStates(List.of("  ")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClaimDueOptions.builder("page", "w")
                                .state(null)
                                .preferStates(List.of("draw", "draw")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClaimDueOptions.builder("page", "w")
                                .state(null)
                                .preferStates(List.of("running")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClaimDueOptions.builder("page", "w")
                                .state(null)
                                .preferStates(List.of("RUNNING")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClaimDueOptions.builder("page", "w")
                                .state(null)
                                .preferStates(List.of("any")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClaimDueOptions.builder("page", "w")
                                .state(null)
                                .preferStates(List.of("ANY")));

        // Must match claimed state / states when scoped.
        assertThrows(
                IllegalArgumentException.class,
                () -> ClaimDueOptions.builder("page", "w").preferStates(List.of("draw")).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClaimDueOptions.builder("page", "w")
                                .states(List.of("draw", "letter"))
                                .preferStates(List.of("color"))
                                .build());

        ClaimDueOptions scopedValid =
                ClaimDueOptions.builder("page", "w")
                        .states(List.of("draw", "letter"))
                        .preferStates(List.of("draw"))
                        .build();
        assertEquals(List.of("draw"), scopedValid.preferStates());
    }

    @Test
    void encodesTextFormAndRefusesPreferStatesOnReclaim() {
        List<List<Object>> sent = new ArrayList<>();
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            sent.add(List.copyOf(command));
                            return List.of();
                        });

        ClaimDueOptions statesOnly =
                ClaimDueOptions.builder("page", "w")
                        .states(List.of("letter", "draw"))
                        .partitionKey("ANY")
                        .preferStates(List.of("draw"))
                        .preferWindowMs(10_000)
                        .build();
        client.claimDue(statesOnly);
        assertEquals(
                List.of("PREFER_STATES", 1, "draw", "PREFER_WINDOW_MS", 10_000L),
                tailFrom(sent.get(0), "PREFER_STATES"));
        assertFalse(sent.get(0).contains("PREFER_PARTITIONS"));

        sent.clear();
        ClaimDueOptions both =
                ClaimDueOptions.builder("page", "w")
                        .state(null)
                        .partitionKey("ANY")
                        .preferPartitions(List.of("book-7"))
                        .preferStates(List.of("draw", "ink"))
                        .preferWindowMs(12_000)
                        .build();
        client.claimJobs(both);
        assertEquals(
                List.of(
                        "PREFER_PARTITIONS",
                        1,
                        "book-7",
                        "PREFER_STATES",
                        2,
                        "draw",
                        "ink",
                        "PREFER_WINDOW_MS",
                        12_000L),
                tailFrom(sent.get(0), "PREFER_PARTITIONS"));

        // reclaim / reclaimJobs MUST NOT take preferStates.
        sent.clear();
        assertThrows(IllegalArgumentException.class, () -> client.reclaim(both));
        assertThrows(IllegalArgumentException.class, () -> client.reclaimJobs(both));
        assertTrue(sent.isEmpty());
    }

    @Test
    void encodesCompactBinaryBodyWithBit0x40AndSharedWindow() throws IOException {
        ClaimDueOptions base =
                ClaimDueOptions.builder("page", "w")
                        .state(null)
                        .partitionKey("ANY")
                        .jobOnly(true)
                        .build();
        byte[] plain = NativeCompactFlowRequestCodec.encodeClaimDue(base, 30_000, 1);
        int modeIndex = plain.length - 1 - Integer.BYTES - "ANY".length();
        assertEquals(0x01, plain[modeIndex]);

        // States only: mode = 0x41, window = -1L, then states list.
        ClaimDueOptions statesOnly =
                ClaimDueOptions.builder("page", "w")
                        .state(null)
                        .partitionKey("ANY")
                        .preferStates(List.of("draw", "letter"))
                        .jobOnly(true)
                        .build();
        byte[] expectedStates = Arrays.copyOf(plain, plain.length);
        expectedStates[modeIndex] = (byte) 0x41;
        assertArrayEquals(
                appendPreference(expectedStates, -1L, List.of(), List.of("draw", "letter")),
                NativeCompactFlowRequestCodec.encodeClaimDue(statesOnly, 30_000, 1));

        // Both partitions and states: mode = 0xC1 (0x80 | 0x40 | 0x01), window ONCE, partitions,
        // then states.
        ClaimDueOptions both =
                ClaimDueOptions.builder("page", "w")
                        .state(null)
                        .partitionKey("ANY")
                        .preferPartitions(List.of("book-7"))
                        .preferStates(List.of("draw", "letter"))
                        .preferWindowMs(7_500)
                        .jobOnly(true)
                        .build();
        byte[] expectedBoth = Arrays.copyOf(plain, plain.length);
        expectedBoth[modeIndex] = (byte) 0xC1;
        assertArrayEquals(
                appendPreference(
                        expectedBoth, 7_500L, List.of("book-7"), List.of("draw", "letter")),
                NativeCompactFlowRequestCodec.encodeClaimDue(both, 30_000, 1));
    }

    @Test
    void nativeCapabilityGateRefusesPreferStatesLocallyOnPre0218Servers() throws Exception {
        ClaimDueOptions claim =
                ClaimDueOptions.builder("page", "w")
                        .state(null)
                        .partitionKey("ANY")
                        .preferStates(List.of("draw"))
                        .build();
        CompleteManyOptions complete =
                CompleteManyOptions.builder(List.of(new ClaimedItem("f1", "tok", 1L, "p1")))
                        .build();

        // Server advertises claim_preference=true (0.2.12) but NOT claim_state_preference (0.2.18).
        List<NativeFrame> sent =
                requestsTo(
                        helloMap(true, false),
                        client -> {
                            ClaimPreferenceUnsupportedException dueErr =
                                    assertThrows(
                                            ClaimPreferenceUnsupportedException.class,
                                            () -> client.claimDue(claim));
                            assertTrue(dueErr.getMessage().contains("0.2.18"), dueErr.getMessage());

                            ClaimPreferenceUnsupportedException jobsErr =
                                    assertThrows(
                                            ClaimPreferenceUnsupportedException.class,
                                            () -> client.claimJobs(claim));
                            assertTrue(
                                    jobsErr.getMessage().contains("0.2.18"), jobsErr.getMessage());

                            ClaimPreferenceUnsupportedException pushErr =
                                    assertThrows(
                                            ClaimPreferenceUnsupportedException.class,
                                            () ->
                                                    client.openPushSubscription(
                                                            PushSubscriptionOptions.builder(claim)
                                                                    .build()));
                            assertTrue(
                                    pushErr.getMessage().contains("0.2.18"), pushErr.getMessage());

                            assertThrows(
                                    FlowCompleteAndClaimUnsupportedException.class,
                                    () ->
                                            client.completeAndClaim(
                                                    CompleteAndClaimOptions.builder(claim)
                                                            .complete(complete)
                                                            .noFallback(true)
                                                            .build()));

                            CompleteAndClaimResult fallback =
                                    client.completeAndClaim(
                                            CompleteAndClaimOptions.builder(claim)
                                                    .complete(complete)
                                                    .build());
                            assertEquals(1, fallback.completed());
                            assertInstanceOf(
                                    ClaimPreferenceUnsupportedException.class,
                                    fallback.claimError());
                        });

        // Only COMPLETE_MANY (0x0210) from the fallback completeAndClaim was ever sent; zero
        // claims or push subscribes!
        assertEquals(
                List.of(0x0210), sent.stream().map(frame -> frame.identity().opcode()).toList());
    }

    @Test
    void nativeServerWithClaimStatePreferenceReceivesCompactFrames() throws Exception {
        ClaimDueOptions claim =
                ClaimDueOptions.builder("page", "w")
                        .state(null)
                        .partitionKey("ANY")
                        .preferPartitions(List.of("book-7"))
                        .preferStates(List.of("draw"))
                        .preferWindowMs(5_000)
                        .build();
        byte[] expectedBody =
                NativeCompactFlowRequestCodec.encodeClaimDue(claim, claim.leaseMs(), claim.limit());

        List<NativeFrame> sent =
                requestsTo(
                        helloMap(true, true),
                        client -> {
                            client.claimJobs(claim);
                            client.openPushSubscription(
                                            PushSubscriptionOptions.builder(claim)
                                                    .maxBatch(1)
                                                    .build())
                                    .close();
                        });

        assertEquals(
                List.of(
                        NativeProtocol.OP_FLOW_CLAIM_DUE,
                        NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE,
                        NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE),
                sent.stream().map(frame -> frame.identity().opcode()).toList());
        for (NativeFrame frame : sent.subList(0, 2)) {
            byte[] end = frame.body();
            assertArrayEquals(
                    expectedBody,
                    Arrays.copyOfRange(end, end.length - expectedBody.length, end.length));
        }
    }

    @Test
    void mapsHttpOlderServerRefusalForPreferStatesCleanly() {
        FerricStoreClient olderHttp =
                FerricStoreClient.fromExecutor(
                        command -> {
                            throw new HttpCommandException(
                                    "ERR unknown FLOW.CLAIM_DUE option PREFER_STATES",
                                    "bad_request",
                                    false,
                                    true,
                                    null,
                                    Map.of());
                        });
        ClaimDueOptions claim =
                ClaimDueOptions.builder("page", "w")
                        .state(null)
                        .preferStates(List.of("draw"))
                        .build();
        ClaimPreferenceUnsupportedException mappedDue =
                assertThrows(
                        ClaimPreferenceUnsupportedException.class, () -> olderHttp.claimDue(claim));
        assertTrue(mappedDue.getMessage().contains("0.2.18"), mappedDue.getMessage());

        ClaimPreferenceUnsupportedException mappedJobs =
                assertThrows(
                        ClaimPreferenceUnsupportedException.class,
                        () -> olderHttp.claimJobs(claim));
        assertTrue(mappedJobs.getMessage().contains("0.2.18"), mappedJobs.getMessage());

        // Real validation errors must NOT be misclassified as unsupported!
        FerricStoreClient validationServer =
                FerricStoreClient.fromExecutor(
                        command -> {
                            throw new HttpCommandException(
                                    "ERR flow prefer_states exceeds maximum 16",
                                    "error",
                                    false,
                                    true,
                                    null,
                                    Map.of());
                        });
        HttpCommandException realErr =
                assertThrows(HttpCommandException.class, () -> validationServer.claimDue(claim));
        assertTrue(realErr.getMessage().contains("exceeds maximum 16"), realErr.getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void workflowAndQueueWorkersSupportPreferStatesStaticAndSupplier(boolean async)
            throws Exception {
        List<List<Object>> sent = new ArrayList<>();
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        command -> {
                            sent.add(List.copyOf(command));
                            return List.of();
                        });

        AtomicReference<List<String>> preferred = new AtomicReference<>(List.of("draw"));
        Workflow wf =
                new Workflow(client, "page", "letter")
                        .state("letter", ctx -> Outcomes.complete("lettered"))
                        .state("draw", ctx -> Outcomes.complete("drawn"));

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        assertNotNull(
                                wf.worker("a", List.of("letter", "draw"))
                                        .preferStates(List.of("missing"))));

        WorkflowWorker worker =
                wf.worker("artist-1", List.of("letter", "draw"))
                        .partitionKey("ANY")
                        .preferStates(preferred::get)
                        .preferWindowMs(15_000);

        if (async) {
            assertEquals(
                    0, worker.runOnceAsync(ForkJoinPool.commonPool()).get(5, TimeUnit.SECONDS));
        } else {
            assertEquals(0, worker.runOnce());
        }

        // Single multi-state claim carrying both STATE letter STATE draw and PREFER_STATES 1 draw!
        assertEquals(1, sent.size());
        List<Object> cmd = sent.get(0);
        assertEquals("FLOW.CLAIM_DUE", cmd.get(0));
        assertEquals(
                List.of("PREFER_STATES", 1, "draw", "PREFER_WINDOW_MS", 15_000L),
                tailFrom(cmd, "PREFER_STATES"));

        sent.clear();
        QueueWorker queueWorker =
                new Queue(client, "mail", "queued")
                        .worker("mailer-1")
                        .preferStates(List.of("queued"));
        queueWorker.runOnce(job -> null);
        assertEquals(1, sent.size());
        assertEquals(List.of("PREFER_STATES", 1, "queued"), tailFrom(sent.get(0), "PREFER_STATES"));
    }

    private static List<Object> tailFrom(List<Object> command, String token) {
        int start = command.indexOf(token);
        return start < 0 ? List.of() : command.subList(start, command.size());
    }

    private static byte[] appendPreference(
            byte[] claim, long windowMs, List<String> partitions, List<String> states)
            throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.write(claim);
            out.writeLong(windowMs);
            if (!partitions.isEmpty()) {
                out.writeInt(partitions.size());
                for (String value : partitions) {
                    out.writeInt(value.length());
                    out.write(value.getBytes(StandardCharsets.UTF_8));
                }
            }
            if (!states.isEmpty()) {
                out.writeInt(states.size());
                for (String value : states) {
                    out.writeInt(value.length());
                    out.write(value.getBytes(StandardCharsets.UTF_8));
                }
            }
        }
        return bytes.toByteArray();
    }

    private static Map<String, Object> helloMap(
            boolean claimPreference, boolean claimStatePreference) {
        return MockNativeServerSupport.helloMap(
                claimPreference, claimStatePreference, false, false);
    }

    private static List<NativeFrame> requestsTo(
            Map<String, Object> hello, Consumer<FerricStoreClient> use) throws Exception {
        return MockNativeServerSupport.runSession(
                hello,
                req ->
                        req.identity().opcode() == NativeProtocol.OP_FLOW_CLAIM_DUE
                                ? List.of()
                                : "OK",
                use);
    }
}
