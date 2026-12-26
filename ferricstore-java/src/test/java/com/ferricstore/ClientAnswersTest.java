package com.ferricstore;

import static com.ferricstore.CommandTestSupport.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** What the client makes of answers, and what it sends for arguments that are easy to get wrong. */
@SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops") // a loop here is a list of cases
final class ClientAnswersTest {
    private static final List<ClaimedItem> CLAIMS =
            List.of(
                    new ClaimedItem("order-1", "lease-1", 1L, "p1"),
                    new ClaimedItem("order-2", "lease-2", 1L, "p1"));
    private static final List<FencedItem> FENCED =
            List.of(
                    new FencedItem("order-1", 1L, "lease-1", "p1"),
                    new FencedItem("order-2", 1L, "lease-2", "p1"));

    @Test
    void aBatchWhoseFirstItemIsRefusedSaysWhichItemAndWhy() {
        List<Function<FerricStoreClient, Object>> batches =
                List.of(
                        client -> client.completeMany(CompleteManyOptions.builder(CLAIMS).build()),
                        client -> client.retryMany(RetryManyOptions.builder(CLAIMS).build()),
                        client -> client.failMany(FailManyOptions.builder(CLAIMS).build()),
                        client -> client.cancelMany(CancelManyOptions.builder(FENCED).build()),
                        client ->
                                client.transitionMany(
                                        TransitionManyOptions.builder("running", "paid", FENCED)
                                                .build()));
        for (Function<FerricStoreClient, Object> batch : batches) {
            for (Codec codec : List.of(new JsonCodec(), new RawCodec())) {
                List<Object> refusal = List.of(bytes("error"), bytes("ERR stale flow lease"));
                Answers answers = new Answers(List.of(refusal, bytes("OK")));

                List<?> results =
                        assertInstanceOf(
                                List.class,
                                batch.apply(FerricStoreClient.fromExecutor(answers, codec)));

                assertEquals(2, results.size());
                List<?> first = assertInstanceOf(List.class, results.get(0));
                assertEquals("ERR stale flow lease", Resp.string(first.get(1)));
                assertEquals("OK", Resp.string(results.get(1)));
            }
        }
    }

    @Test
    void aBatchThatAnswersWithRecordsKeepsTheRefusalsBesideThem() {
        Map<Object, Object> record = Resp.testMap("id", "order-2", "state", "completed");
        Answers answers = new Answers(List.of(List.of("error", "ERR stale flow lease"), record));

        List<?> results =
                (List<?>)
                        FerricStoreClient.fromExecutor(answers)
                                .completeMany(CompleteManyOptions.builder(CLAIMS).build());

        assertEquals(List.of("error", "ERR stale flow lease"), results.get(0));
        assertEquals("order-2", assertInstanceOf(FlowRecord.class, results.get(1)).id());
    }

    @Test
    void theClockOfTheServerCountsUnlessTheCallerGivesATime() {
        Answers answers = new Answers("OK");
        FerricStoreClient client = FerricStoreClient.fromExecutor(answers);

        client.create(CreateOptions.builder("order-1", "order").build());
        client.transition(TransitionOptions.builder("order-1", "new", "paid", "lease", 1).build());
        client.create(CreateOptions.builder("order-2", "order").nowMs(7).build());

        assertFalse(answers.calls.get(0).contains("NOW"), answers.calls.toString());
        assertFalse(answers.calls.get(0).contains("RUN_AT"), answers.calls.toString());
        assertFalse(answers.calls.get(1).contains("NOW"), answers.calls.toString());
        assertTrue(answers.calls.get(2).containsAll(List.of("NOW", "RUN_AT", 7L)));
    }

    @Test
    void theSameMapIsAlwaysWrittenAsTheSameJson() {
        Map<String, Object> one = new LinkedHashMap<>();
        one.put("total", 42);
        one.put("customer", "ada");
        Map<String, Object> other = new LinkedHashMap<>();
        other.put("customer", "ada");
        other.put("total", 42);

        assertArrayEquals(new JsonCodec().encode(one), new JsonCodec().encode(other));
        assertEquals("{\"customer\":\"ada\",\"total\":42}", text(new JsonCodec().encode(one)));
    }

    @Test
    void aMapWhoseKeysCannotBeSortedIsStillWritten() {
        Map<Object, Object> mixed = new LinkedHashMap<>();
        mixed.put(1, "a");
        mixed.put("b", 2);

        assertEquals("{\"1\":\"a\",\"b\":2}", text(new JsonCodec().encode(mixed)));
    }

    @Test
    void theTextCodecsDoNotLoseWhatHasNoTextForm() {
        for (Codec codec : List.of(new RawCodec(), new StringCodec())) {
            assertEquals("{\"to\":\"ann\"}", text(codec.encode(Map.of("to", "ann"))));
            assertEquals("[1,2]", text(codec.encode(List.of(1, 2))));
            assertEquals("[1,2]", text(codec.encode(new int[] {1, 2})));
            assertEquals("{\"name\":\"ann\"}", text(codec.encode(new Person("ann"))));
            assertEquals("ann", text(codec.encode(bytes("ann"))));
            assertEquals("42", text(codec.encode(42)));
        }
    }

    @Test
    void theTextCodecsSerializeJavaTimeAndOptionalsAsJsonAndRejectUnserializablePojos() {
        java.time.Instant now = java.time.Instant.parse("2026-12-26T00:00:00Z");
        java.time.LocalDate day = java.time.LocalDate.of(2026, 12, 26);
        Duration span = Duration.ofSeconds(30);
        java.time.Period week = java.time.Period.ofDays(7);
        java.time.ZoneId utc = java.time.ZoneId.of("UTC");
        for (Codec codec : List.of(new RawCodec(), new StringCodec())) {
            assertEquals(
                    "{\"day\":\"2026-12-26\",\"opt\":\"x\",\"ts\":\"2026-12-26T00:00:00Z\"}",
                    text(
                            codec.encode(
                                    Map.of(
                                            "ts",
                                            now,
                                            "day",
                                            day,
                                            "opt",
                                            java.util.Optional.of("x")))));
            assertEquals(
                    "{\"d\":1.5,\"empty\":null,\"i\":7,\"l\":9,\"period\":\"P7D\",\"span\":\"PT30S\",\"zone\":\"UTC\"}",
                    text(
                            codec.encode(
                                    Map.of(
                                            "empty",
                                            java.util.Optional.empty(),
                                            "i",
                                            java.util.OptionalInt.of(7),
                                            "l",
                                            java.util.OptionalLong.of(9L),
                                            "d",
                                            java.util.OptionalDouble.of(1.5),
                                            "span",
                                            span,
                                            "period",
                                            week,
                                            "zone",
                                            utc))));
            assertEquals("[\"2026-12-26T00:00:00Z\"]", text(codec.encode(List.of(now))));
            assertEquals(
                    "{\"ts\":\"2026-12-26T00:00:00Z\"}", text(codec.encode(new Timestamped(now))));
            assertEquals("[\"2026-12-26T00:00:00Z\"]", text(codec.encode(new Object[] {now})));

            FerricStoreException refused =
                    assertThrows(
                            FerricStoreException.class,
                            () -> codec.encode(Map.of("it", new UnserializablePojo(), "n", 1)));
            assertEquals("failed to write the value as JSON text", refused.getMessage());

            FerricStoreException wrappedRefused =
                    assertThrows(
                            FerricStoreException.class,
                            () ->
                                    codec.encode(
                                            Map.of(
                                                    "opt",
                                                    java.util.Optional.of(
                                                            new UnserializablePojo()))));
            assertEquals("failed to write the value as JSON text", wrappedRefused.getMessage());
        }
    }

    @Test
    void aSignalWithoutValuesOrStatesNeedsNoEmptyCollections() {
        Answers answers = new Answers("OK");
        FerricStoreClient client = FerricStoreClient.fromExecutor(answers);

        client.signal("ticket-9", "customer-wrote", null, "customer-7", null);
        client.signal("ticket-9", "customer-wrote", null, "customer-7", null, null);

        assertEquals(2, answers.calls.size());
        assertFalse(answers.calls.get(0).contains("VALUE"));
    }

    @Test
    void aSignalThatMovesAFlowSaysThatItNeedsTheStates() {
        Answers answers = new Answers("OK");
        FerricStoreClient client = FerricStoreClient.fromExecutor(answers);

        IllegalArgumentException refused =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> client.signal("order-1", "paid", "paid", "p1", Map.of()));

        assertTrue(refused.getMessage().contains("ifState"), refused.getMessage());
        assertEquals(List.of(), answers.calls);
    }

    @Test
    void sharedValuesReachItemsThatHaveTheirOwn() {
        Answers answers = new Answers("OK");
        CreateItem own =
                new CreateItem(
                        "letter-1", "ann", null, ordered("name", "Ann", "sale", "x"), Map.of());

        FerricStoreClient.fromExecutor(answers)
                .createMany(
                        CreateManyOptions.builder(
                                        "send-email", List.of(own, new CreateItem("letter-2", "b")))
                                .value("sale", "april")
                                .build());

        List<Object> call = answers.calls.get(0);
        String sent = texts(call.subList(call.indexOf("ITEMS_EXT") + 2, call.size()));
        assertEquals("letter-1 - ann 2 sale x name Ann 0 letter-2 - b 1 sale april 0", sent);
    }

    @Test
    void puttingTheSameJobsInTwiceMakesThemOnce() {
        Answers answers = new Answers("OK");
        new QueueClient(FerricStoreClient.fromExecutor(answers))
                .queue("send-email")
                .enqueueMany(List.of(new CreateItem("letter-1", "ann")));

        List<Object> call = answers.calls.get(0);
        assertEquals("true", call.get(call.indexOf("IDEMPOTENT") + 1));
    }

    @Test
    void anEmptyDigestHasNoSmallestValue() {
        TDigestStore empty = FerricStoreClient.fromExecutor(new Answers(bytes("nan"))).tdigest();

        assertTrue(Double.isNaN(empty.min("latency")));
        assertTrue(Double.isNaN(empty.max("latency")));
        assertTrue(Double.isNaN(empty.trimmedMean("latency", 0.1, 0.9)));
        assertEquals(Double.NEGATIVE_INFINITY, Resp.decimal(bytes("-inf")));
        assertEquals(Double.POSITIVE_INFINITY, Resp.decimal(bytes("inf")));
    }

    @Test
    void aConsumerGroupThatExistsIsNotAnOverloadedServer() {
        NativeServerException answer =
                new NativeServerException(
                        NativeProtocol.STATUS_BUSY,
                        Map.of("message", "BUSYGROUP Consumer Group name already exists"));

        assertEquals(NativeServerException.class, FerricStoreErrors.map(answer).getClass());
    }

    @Test
    void everyPrefixOfTheHotnessReportHasItsRow() {
        Answers answers =
                new Answers(
                        List.of(
                                "hot_reads",
                                "9",
                                "top_n",
                                "10",
                                "prefix",
                                "user",
                                "hot",
                                "5",
                                "cold",
                                "1",
                                "cold_pct",
                                "16.67",
                                "prefix",
                                "cart",
                                "hot",
                                "4",
                                "cold",
                                "0",
                                "cold_pct",
                                "0.00"));

        Map<String, Object> report =
                FerricStoreClient.fromExecutor(answers).ferricstoreHotness("TOP", 10);

        assertEquals("9", report.get("hot_reads"));
        List<?> prefixes = assertInstanceOf(List.class, report.get("prefixes"));
        assertEquals(
                List.of("user", "cart"),
                prefixes.stream().map(row -> ((Map<?, ?>) row).get("prefix")).toList());
        assertFalse(report.containsKey("prefix"));
    }

    @Test
    void aSchedulesPayloadGoesThroughTheCodec() {
        Answers answers = new Answers(Map.of("id", "report"));
        FlowSchedules schedules =
                FerricStoreClient.fromExecutor(answers, new JsonCodec()).flowSchedules();
        Map<String, Object> target =
                Map.of(
                        "type", "build-report",
                        "payload", Map.of("report", "sales"),
                        "values", Map.of("reader", "ann", "raw", bytes("kept")));

        schedules.create(
                "report", FlowSchedules.CreateOptions.builder(target).everyMs(60_000).build());

        List<Object> call = answers.calls.get(0);
        Map<?, ?> sent = (Map<?, ?>) call.get(call.indexOf("TARGET") + 1);
        assertEquals("{\"report\":\"sales\"}", text((byte[]) sent.get("payload")));
        Map<?, ?> values = (Map<?, ?>) sent.get("values");
        assertEquals("\"ann\"", text((byte[]) values.get("reader")));
        assertEquals("kept", text((byte[]) values.get("raw")));
    }

    @Test
    void aTransactionTellsWhetherAWatchedKeyHadChanged() {
        assertTrue(executed(null).aborted());
        assertFalse(executed(List.of(1L)).aborted());
    }

    @Test
    void aParentThatDoesNotWaitNeedsOnlyItsNextState() {
        Answers answers = new Answers("OK");

        FerricStoreClient.fromExecutor(answers)
                .spawnChildren(
                        SpawnChildrenOptions.builder(
                                        "order-1", List.of(new ChildSpec("a", "pack", "lamp")))
                                .waitMode("none")
                                .success("packed")
                                .build());

        List<Object> call = answers.calls.get(0);
        assertEquals("packed", call.get(call.indexOf("SUCCESS") + 1));
        assertEquals("packed", call.get(call.indexOf("FAILURE") + 1));
    }

    private static FerricStoreTransaction executed(Object answer) {
        FerricStoreTransaction transaction =
                new FerricStoreTransaction(() -> new Session(answer), new RawCodec(), List.of());
        transaction.execute();
        return transaction;
    }

    private static Map<String, Object> ordered(String... namesAndValues) {
        Map<String, Object> values = new LinkedHashMap<>();
        for (int index = 1; index < namesAndValues.length; index += 2) {
            values.put(namesAndValues[index - 1], namesAndValues[index]);
        }
        return values;
    }

    private static String texts(List<Object> values) {
        return String.join(" ", values.stream().map(Resp::string).toList());
    }

    private static String text(byte[] value) {
        return Resp.string(value);
    }

    private record Person(String name) {}

    private record Timestamped(java.time.Instant ts) {}

    /** Has no readable properties, so Jackson refuses it. */
    private static final class UnserializablePojo {}

    private static final class Answers implements CommandExecutor {
        private final Object answer;
        private final List<List<Object>> calls = new ArrayList<>();

        private Answers(Object answer) {
            this.answer = answer;
        }

        @Override
        public Object execute(List<Object> args) {
            calls.add(List.copyOf(args));
            return answer;
        }
    }

    private record Session(Object executed) implements SessionCommandExecutor {
        @Override
        public Object execute(List<Object> args) {
            return "EXEC".equals(args.get(0)) ? executed : "OK";
        }

        @Override
        public Object pollEvent(Duration timeout) {
            return null;
        }

        @Override
        public void close() {}
    }
}
