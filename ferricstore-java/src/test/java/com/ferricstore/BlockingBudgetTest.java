package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

final class BlockingBudgetTest {
    @Test
    void honorsFlowReclaimBlockTimeoutAndZeroDisableDefault() {
        BlockingBudget bounded =
                BlockingBudget.of(
                        "FLOW.RECLAIM",
                        List.of("jobs", "WORKER", "worker-1", "LEASE_MS", 30_000, "BLOCK", 60_000));
        assertEquals(Duration.ofMillis(60_000), bounded.extension());
        assertFalse(bounded.disableDefault());

        BlockingBudget unbounded =
                BlockingBudget.of(
                        "FLOW.RECLAIM", List.of("jobs", "WORKER", "worker-1", "BLOCK", 0));
        assertTrue(unbounded.disableDefault());
        assertEquals(Duration.ZERO, unbounded.extension());
    }

    @Test
    void skipsPositionalTypeAndRespectsClaimOptionArities() {
        // Flow type named "block" followed by BLOCK 60000.
        BlockingBudget blockType =
                BlockingBudget.of(
                        "FLOW.CLAIM_DUE", List.of("block", "WORKER", "w", "BLOCK", 60_000));
        assertEquals(Duration.ofMillis(60_000), blockType.extension());
        assertFalse(blockType.disableDefault());

        // Flow type named "block" with no BLOCK option must not match positional type.
        assertEquals(BlockingBudget.NONE, BlockingBudget.of("FLOW.CLAIM_DUE", List.of("block", 0)));

        // Worker named "block" must not match as the BLOCK option.
        assertEquals(
                BlockingBudget.NONE,
                BlockingBudget.of(
                        "FLOW.CLAIM_DUE", List.of("jobs", "WORKER", "block", "LIMIT", 1)));
        assertEquals(
                Duration.ofMillis(60_000),
                BlockingBudget.of(
                                "FLOW.CLAIM_DUE",
                                List.of("jobs", "WORKER", "block", "BLOCK", 60_000))
                        .extension());

        // PARTITIONS 2 block 0 and PREFER_PARTITIONS 2 block 0 must not disable timeouts.
        assertEquals(
                BlockingBudget.NONE,
                BlockingBudget.of("FLOW.CLAIM_DUE", List.of("jobs", "PARTITIONS", 2, "block", 0)));
        assertEquals(
                BlockingBudget.NONE,
                BlockingBudget.of(
                        "FLOW.CLAIM_DUE", List.of("jobs", "PREFER_PARTITIONS", 2, "block", 0)));
        assertEquals(
                BlockingBudget.NONE,
                BlockingBudget.of(
                        "FLOW.CLAIM_DUE", List.of("jobs", "PREFER_STATES", 2, "block", 0)));
        assertEquals(
                BlockingBudget.NONE,
                BlockingBudget.of("FLOW.RECLAIM", List.of("jobs", "PARTITIONS", 2, "block", 0)));
        assertEquals(
                BlockingBudget.NONE,
                BlockingBudget.of(
                        "FLOW.RECLAIM", List.of("jobs", "PREFER_PARTITIONS", 2, "block", 0)));

        // Real BLOCK after counted/flag/arity-varying options is still parsed cleanly.
        BlockingBudget complex =
                BlockingBudget.of(
                        "FLOW.CLAIM_DUE",
                        List.of(
                                "block",
                                "PARTITIONS",
                                2,
                                "block",
                                0,
                                "PREFER_PARTITIONS",
                                2,
                                "block",
                                0,
                                "PREFER_STATES",
                                2,
                                "block",
                                0,
                                "STATES",
                                2,
                                "block",
                                0,
                                "FULL",
                                "NOPAYLOAD",
                                "PAYLOAD",
                                "MAXBYTES",
                                1024,
                                "ATTRIBUTE",
                                "block",
                                0,
                                "BLOCK",
                                60_000));
        assertEquals(Duration.ofMillis(60_000), complex.extension());
        assertFalse(complex.disableDefault());

        // FULL with explicit boolean value and bare PAYLOAD before BLOCK.
        BlockingBudget withFullBool =
                BlockingBudget.of(
                        "FLOW.CLAIM_DUE",
                        List.of("jobs", "FULL", "true", "PAYLOAD", "BLOCK", 12_500));
        assertEquals(Duration.ofMillis(12_500), withFullBool.extension());
    }

    @Test
    void parsesScheduleFireDueInOptionValuePairs() {
        assertEquals(
                BlockingBudget.NONE,
                BlockingBudget.of(
                        "FLOW.SCHEDULE.FIRE_DUE", List.of("WORKER", "block", "LIMIT", 1)));
        assertEquals(
                Duration.ofMillis(60_000),
                BlockingBudget.of(
                                "FLOW.SCHEDULE.FIRE_DUE",
                                List.of("WORKER", "block", "BLOCK", 60_000))
                        .extension());
    }

    @Test
    void nativeBlockingBudgetUnwrapsCommandExecWrapper() {
        BlockingBudget wrappedClaim =
                NativeExecutor.blockingBudget(
                        List.of(
                                "COMMAND_EXEC",
                                "FLOW.CLAIM_DUE",
                                "block",
                                "WORKER",
                                "w",
                                "BLOCK",
                                60_000));
        assertEquals(Duration.ofMillis(60_000), wrappedClaim.extension());

        BlockingBudget wrappedReclaim =
                NativeExecutor.blockingBudget(
                        List.of(
                                "COMMAND_EXEC".getBytes(StandardCharsets.UTF_8),
                                "FLOW.RECLAIM",
                                "jobs",
                                "BLOCK",
                                45_000));
        assertEquals(Duration.ofMillis(45_000), wrappedReclaim.extension());

        BlockingBudget wrappedBlpop =
                NativeExecutor.blockingBudget(
                        List.of("COMMAND_EXEC", "COMMAND_EXEC", "BLPOP", "queue", 20));
        assertEquals(Duration.ofSeconds(20), wrappedBlpop.extension());

        assertEquals(
                BlockingBudget.NONE,
                NativeExecutor.blockingBudget(
                        List.of(
                                "COMMAND_EXEC",
                                "FLOW.CLAIM_DUE",
                                "jobs",
                                "PARTITIONS",
                                2,
                                "block",
                                0)));
    }
}
