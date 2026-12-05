package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class FlowForksTest {
    private static final class RecordingExecutor implements CommandExecutor {
        private final List<List<Object>> calls = new ArrayList<>();
        private final Object reply;

        RecordingExecutor(Object reply) {
            this.reply = reply;
        }

        @Override
        public Object execute(List<Object> args) {
            calls.add(List.copyOf(args));
            return reply;
        }
    }

    @Test
    void forkSendsTheCommandAndReturnsTheForks() {
        RecordingExecutor executor =
                new RecordingExecutor(
                        Map.of(
                                "ids", List.of("page-1270~bench~a~0", "page-1270~bench~a~1"),
                                "type", "comic_page#fork:bench:a",
                                "partition_key", "__flow_fork__:bench"));
        FerricStoreClient client = FerricStoreClient.fromExecutor(executor);

        Map<String, Object> fork =
                client.flowForks()
                        .fork(
                                "page-1270",
                                "1764885720000-42",
                                "bench",
                                "a",
                                FlowForks.ForkOptions.builder()
                                        .count(2)
                                        .partitionKey("realm-7")
                                        .ttlMs(604_800_000L)
                                        .attribute("code", "v41")
                                        .build());

        assertEquals(
                List.of(
                        "FLOW.FORK",
                        "page-1270",
                        "TO_EVENT",
                        "1764885720000-42",
                        "GROUP",
                        "bench",
                        "ARM",
                        "a",
                        "COUNT",
                        2,
                        "PARTITION",
                        "realm-7",
                        "TTL_MS",
                        604_800_000L,
                        "ATTRIBUTE",
                        "code",
                        "v41"),
                executor.calls.get(0));
        assertEquals("comic_page#fork:bench:a", fork.get("type"));
        assertEquals(List.of("page-1270~bench~a~0", "page-1270~bench~a~1"), fork.get("ids"));
    }

    @Test
    void getAndCancelNameTheGroup() {
        RecordingExecutor executor = new RecordingExecutor(Map.of("group", "bench"));
        FerricStoreClient client = FerricStoreClient.fromExecutor(executor);

        client.flowForks().get("bench");
        client.flowForks().cancel("bench", "done");

        assertEquals(List.of("FLOW.FORK.GET", "bench"), executor.calls.get(0));
        assertEquals(List.of("FLOW.FORK.CANCEL", "bench", "REASON", "done"), executor.calls.get(1));
    }

    @Test
    void aForkClaimNamesTheArmAndRefusesAPartition() {
        RecordingExecutor executor = new RecordingExecutor(List.of());
        FerricStoreClient client = FerricStoreClient.fromExecutor(executor);

        client.claimDue(
                ClaimDueOptions.builder("comic_page", "bench-v42")
                        .state("lettering")
                        .fork("bench", "b")
                        .build());

        List<Object> sent = executor.calls.get(0);
        assertEquals(
                List.of("FORK_GROUP", "bench", "FORK_ARM", "b"),
                sent.subList(sent.size() - 4, sent.size()));

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        client.claimDue(
                                ClaimDueOptions.builder("comic_page", "bench-v42")
                                        .partitionKey("realm-7")
                                        .fork("bench", "b")
                                        .build()));
    }
}
