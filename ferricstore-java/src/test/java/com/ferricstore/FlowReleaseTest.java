package com.ferricstore;

import static com.ferricstore.CommandTestSupport.assertCommand;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

final class FlowReleaseTest {
    private static final ClaimedItem ONE = new ClaimedItem("flow-1", "lease-1", 1, "p1");
    private static final ClaimedItem TWO = new ClaimedItem("flow-2", "lease-2", 2, "p2");

    @Test
    void releaseSendsTheLeaseTheDelayAndTheReason() {
        RecordingExecutor executor = new RecordingExecutor("OK");
        FerricStoreClient client = FerricStoreClient.fromExecutor(executor);

        client.release(
                ReleaseOptions.builder("flow-1", "lease-1", 7)
                        .partitionKey("p1")
                        .runAtMs(200)
                        .reason("deploy")
                        .nowMs(100)
                        .build());
        client.release(ReleaseOptions.builder("flow-1", "lease-1", 7).nowMs(100).build());

        assertCommand(
                List.of(
                        "FLOW.RELEASE",
                        "flow-1",
                        "lease-1",
                        "FENCING",
                        7L,
                        "NOW",
                        100L,
                        "PARTITION",
                        "p1",
                        "RUN_AT",
                        200L,
                        "REASON",
                        "deploy"),
                executor.calls.get(0));
        assertCommand(
                List.of("FLOW.RELEASE", "flow-1", "lease-1", "FENCING", 7L, "NOW", 100L),
                executor.calls.get(1));
    }

    @Test
    void releaseManyNamesTheItemsTheServerRejected() {
        RecordingExecutor executor =
                new RecordingExecutor(List.of("OK", List.of("error", "ERR stale flow lease")));
        FerricStoreClient client = FerricStoreClient.fromExecutor(executor);

        ReleaseManyResult result =
                client.releaseMany(
                        ReleaseManyOptions.builder(List.of(ONE, TWO))
                                .independent(true)
                                .runAtMs(200)
                                .reason("deploy")
                                .nowMs(100)
                                .build());

        assertEquals(1, result.released());
        assertEquals(
                List.of(new ReleaseItemFailure(TWO, "ERR stale flow lease")), result.failures());
        assertCommand(
                List.of(
                        "FLOW.RELEASE_MANY",
                        "MIXED",
                        "RUN_AT",
                        200L,
                        "REASON",
                        "deploy",
                        "NOW",
                        100L,
                        "INDEPENDENT",
                        "true",
                        "ITEMS",
                        "flow-1",
                        "p1",
                        "lease-1",
                        1L,
                        "flow-2",
                        "p2",
                        "lease-2",
                        2L),
                executor.calls.get(0));
    }

    @Test
    void releaseManyReadsOneAcknowledgementForAllAndSkipsAnEmptyList() {
        RecordingExecutor executor = new RecordingExecutor("OK");
        FerricStoreClient client = FerricStoreClient.fromExecutor(executor);

        assertEquals(
                new ReleaseManyResult(0, List.of()),
                client.releaseMany(ReleaseManyOptions.builder(List.of()).build()));
        assertTrue(executor.calls.isEmpty());
        assertEquals(
                new ReleaseManyResult(2, List.of()),
                client.releaseMany(
                        ReleaseManyOptions.builder(List.of(ONE, TWO)).partitionKey("p").build()));
    }

    @Test
    void releaseManyRefusesAReplyThatDoesNotFitTheRequest() {
        for (Object reply :
                List.of(List.of("OK"), List.of("OK", 7L), List.of("OK", List.of("x", "y")), 7L)) {
            assertThrows(
                    FerricStoreException.class,
                    () -> FlowReleases.parse(reply, List.of(ONE, TWO)),
                    String.valueOf(reply));
        }
    }

    @Test
    void releaseOptionsRefuseWhatTheServerWould() {
        assertThrows(
                IllegalArgumentException.class,
                () -> ReleaseOptions.builder("", "lease-1", 1).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> ReleaseOptions.builder("flow-1", "lease-1", -1).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> ReleaseOptions.builder("flow-1", "lease-1", 1).runAtMs(-1).build());
        // 33 two-byte characters: the limit counts bytes.
        String tooLong = "é".repeat(33);
        assertThrows(
                IllegalArgumentException.class,
                () -> ReleaseOptions.builder("flow-1", "lease-1", 1).reason(tooLong).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> ReleaseOptions.builder("flow-1", "lease-1", 1).reason("").build());
        assertThrows(
                IllegalArgumentException.class,
                () -> ReleaseManyOptions.builder(List.of(ONE)).reason(tooLong).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ReleaseManyOptions.builder(
                                        List.of(new ClaimedItem("flow-1", "lease-1", 1, null)))
                                .build());
        assertThrows(IllegalArgumentException.class, () -> Outcomes.release(tooLong));
        assertEquals("é".repeat(32), Outcomes.release("é".repeat(32)).reason());
    }

    @Test
    void releaseManyHasItsOwnNativeOpcodeAndNoCompactForm() {
        FlowManyCommandEncoder.Prepared prepared =
                FlowManyCommandEncoder.tryPrepare(
                        "FLOW.RELEASE_MANY",
                        List.of(
                                "MIXED",
                                "RUN_AT",
                                200L,
                                "REASON",
                                "deploy",
                                "NOW",
                                100L,
                                "INDEPENDENT",
                                "true",
                                "ITEMS",
                                "flow-1",
                                "p1",
                                "lease-1",
                                1L));

        assertEquals(0x0262, prepared.opcode());
        assertEquals(
                Map.of(
                        "run_at_ms",
                        200L,
                        "reason",
                        "deploy",
                        "now_ms",
                        100L,
                        "independent",
                        true,
                        "items",
                        List.of(List.of("flow-1", "p1", "lease-1", 1L))),
                prepared.payload());
        assertNull(NativeFlowManyCodec.tryEncode(prepared));
    }

    @Test
    void releaseManyIsRoutedByItsFirstFlow() {
        assertEquals(
                "flow-1",
                NativeRouting.routeKey(
                        List.of("FLOW.RELEASE_MANY", "p1", "ITEMS", "flow-1", "lease-1", 1L)));
    }

    @Test
    void policyLimitsReleases() {
        RecordingExecutor executor = new RecordingExecutor("OK");
        FerricStoreClient client = FerricStoreClient.fromExecutor(executor);

        client.installPolicy("order", FlowPolicyOptions.builder().maxReleases(0).build());

        assertEquals(
                List.of("FLOW.POLICY.SET", "order", "MAX_RELEASES", 0L), executor.calls.get(0));
        assertNull(FlowPolicyOptions.builder().build().maxReleases());
        assertThrows(
                IllegalArgumentException.class, () -> FlowPolicyOptions.builder().maxReleases(-1));
        assertThrows(
                IllegalArgumentException.class,
                () -> FlowPolicyOptions.builder().maxReleases(1_000_001));
    }

    @Test
    void recordShowsHowOftenItWasReleased() {
        assertEquals(3, Resp.record(flowRecord("releases", 3L), new RawCodec()).releases());
        assertEquals(0, Resp.record(flowRecord("version", 1L), new RawCodec()).releases());
    }

    @Test
    void queueHandlerHandsItsFlowBack() {
        RecordingExecutor executor = new RecordingExecutor("OK");
        executor.claimed = List.of(flowRecord("version", 1L));
        QueueWorker worker =
                new Queue(FerricStoreClient.fromExecutor(executor), "email", "queued")
                        .worker("w")
                        .batchSize(1);

        assertEquals(
                new QueueWorkerResult(1, 0, 0, 0, 1),
                worker.runOnce(job -> new ReleaseOutcome("wrong model", 900L)));

        assertRelease(executor.only("FLOW.RELEASE"), "wrong model", 900L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void workflowHandlerHandsItsFlowBack(boolean async) throws Exception {
        RecordingExecutor executor = new RecordingExecutor("OK");
        executor.claimed = List.of(flowRecord("version", 1L));
        WorkflowWorker worker =
                new Workflow(FerricStoreClient.fromExecutor(executor), "order", "created")
                        .state("created", context -> Outcomes.release("wrong model"))
                        .worker("w", List.of("created"))
                        .batchSize(1);

        if (async) {
            java.util.concurrent.ExecutorService threads =
                    java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                assertEquals(
                        1,
                        worker.runOnceAsync(threads).get(5, java.util.concurrent.TimeUnit.SECONDS));
            } finally {
                threads.shutdownNow();
            }
        } else {
            assertEquals(1, worker.runOnce());
        }

        assertRelease(executor.only("FLOW.RELEASE"), "wrong model", null);
        assertEquals(0, executor.count("FLOW.RETRY"));
    }

    @Test
    void handlerReleaseOfALeaseThatIsGoneIsNotCounted() {
        RecordingExecutor executor = new RecordingExecutor("OK");
        executor.claimed = List.of(flowRecord("version", 1L));
        executor.releaseFailure = new FerricStoreException("ERR stale flow lease");
        QueueWorker worker =
                new Queue(FerricStoreClient.fromExecutor(executor), "email", "queued")
                        .worker("w")
                        .batchSize(1);

        assertEquals(
                new QueueWorkerResult(1, 0, 0, 0, 0), worker.runOnce(job -> Outcomes.release()));

        executor.releaseFailure = new FerricStoreException("ERR unknown command");
        assertThrows(FerricStoreException.class, () -> worker.runOnce(job -> Outcomes.release()));
    }

    private static void assertRelease(List<Object> call, String reason, Long runAtMs) {
        assertEquals(List.of("FLOW.RELEASE", "flow-1", "lease-1"), call.subList(0, 3));
        assertEquals(1L, call.get(call.indexOf("FENCING") + 1));
        assertEquals("p1", call.get(call.indexOf("PARTITION") + 1));
        assertEquals(reason, call.get(call.indexOf("REASON") + 1));
        assertEquals(runAtMs != null, call.contains("RUN_AT"));
        if (runAtMs != null) {
            assertEquals(runAtMs, call.get(call.indexOf("RUN_AT") + 1));
        }
    }

    private static Object flowRecord(String field, Object value) {
        return Resp.testMap(
                "id",
                "flow-1",
                "type",
                "test",
                "state",
                "running",
                "partition_key",
                "p1",
                "lease_token",
                "lease-1",
                "fencing_token",
                1L,
                field,
                value);
    }

    private static final class RecordingExecutor implements CommandExecutor {
        private final Object reply;
        private final List<List<Object>> calls = new ArrayList<>();
        private Object claimed = List.of();
        private RuntimeException releaseFailure;

        private RecordingExecutor(Object reply) {
            this.reply = reply;
        }

        @Override
        public Object execute(List<Object> args) {
            synchronized (calls) {
                calls.add(List.copyOf(args));
                if ("FLOW.CLAIM_DUE".equals(args.get(0))) {
                    return claimed;
                }
                if ("FLOW.RELEASE".equals(args.get(0)) && releaseFailure != null) {
                    throw releaseFailure;
                }
                return reply;
            }
        }

        private long count(String command) {
            synchronized (calls) {
                return calls.stream().filter(call -> command.equals(call.get(0))).count();
            }
        }

        private List<Object> only(String command) {
            synchronized (calls) {
                assertEquals(1, count(command), command);
                return calls.stream().filter(call -> command.equals(call.get(0))).findFirst().get();
            }
        }
    }
}
