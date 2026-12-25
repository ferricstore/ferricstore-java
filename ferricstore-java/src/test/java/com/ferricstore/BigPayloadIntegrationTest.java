package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ForkJoinPool;
import org.junit.jupiter.api.Test;

/** Payloads above the 64 KiB a read returns inline, against a live server. */
final class BigPayloadIntegrationTest {
    private static Map<String, Object> big(String marker) {
        return Map.of("marker", marker, "text", "x".repeat(200_000));
    }

    @Test
    void queueWorkerGetsEveryPayloadWhole() {
        assumeIntegration();
        try (FerricStoreClient client = connectJson()) {
            String run = suffix();
            Queue queue = new QueueClient(client).queue("java-big-queue-" + run);
            Map<String, Object> sent =
                    Map.of(
                            "small-" + run, Map.of("marker", "small", "text", "x"),
                            "big-a-" + run, big("a"),
                            "big-b-" + run, big("b"));
            sent.forEach(queue::enqueue);

            Map<String, Object> seen = new ConcurrentHashMap<>();
            for (int attempt = 0; attempt < 10 && seen.size() < sent.size(); attempt++) {
                queue.worker("java-big-worker-" + run)
                        .batchSize(2)
                        .runOnce(
                                job -> {
                                    seen.put(job.id(), job.payload());
                                    return Map.of("ok", true);
                                });
            }

            assertEquals(sent, seen);
        }
    }

    @Test
    void workflowHandlersGetThePayloadWholeInEveryState() {
        assumeIntegration();
        try (FerricStoreClient client = connectJson()) {
            String run = suffix();
            Map<String, Object> payload = big("workflow");
            Map<String, Object> seen = new ConcurrentHashMap<>();
            Workflow workflow =
                    new WorkflowClient(client).workflow("java-big-flow-" + run, "received");
            workflow.state(
                    "received",
                    ctx -> {
                        seen.put("received", ctx.payload());
                        return Outcomes.transition("stored");
                    });
            workflow.state(
                    "stored",
                    ctx -> {
                        seen.put("stored", ctx.payload());
                        return Outcomes.complete(Map.of("ok", true));
                    });
            workflow.start("doc-" + run, payload);

            for (int attempt = 0; attempt < 10 && seen.size() < 2; attempt++) {
                workflow.worker("java-big-flow-worker-" + run, List.of("received", "stored"))
                        .runOnce();
            }

            assertEquals(Map.of("received", payload, "stored", payload), seen);
        }
    }

    @Test
    void asyncWorkflowWorkerGetsThePayloadWhole() {
        assumeIntegration();
        try (FerricStoreClient client = connectJson()) {
            String run = suffix();
            Map<String, Object> payload = big("async");
            Map<String, Object> seen = new ConcurrentHashMap<>();
            Workflow workflow =
                    new WorkflowClient(client).workflow("java-big-async-" + run, "received");
            workflow.state(
                    "received",
                    ctx -> {
                        seen.put("received", ctx.payload());
                        return Outcomes.complete(Map.of("ok", true));
                    });
            workflow.start("doc-" + run, payload);

            for (int attempt = 0; attempt < 10 && seen.isEmpty(); attempt++) {
                workflow.worker("java-big-async-worker-" + run, List.of("received"))
                        .runOnceAsync(ForkJoinPool.commonPool())
                        .join();
            }

            assertEquals(Map.of("received", payload), seen);
        }
    }

    @Test
    void aStepThatWasDoneBeforeGivesItsWholeResult() {
        assumeIntegration();
        try (FerricStoreClient client = connectJson()) {
            String run = suffix();
            String type = "java-big-step-" + run;
            new QueueClient(client).queue(type).enqueue("step-" + run, "a topic");
            FlowRecord job =
                    client.claimDue(
                                    ClaimDueOptions.builder(type, "java-big-step-worker")
                                            .state("queued")
                                            .build())
                            .get(0);
            Map<String, Object> report = big("report");

            ClaimedItem stepped = client.step(job, "write", () -> report, "written").job();
            DurableStepResult<Object> again =
                    client.step(
                            stepped,
                            "write",
                            () -> {
                                throw new IllegalStateException("the step ran again");
                            },
                            "written");

            assertTrue(again.replayed());
            assertEquals(report, again.result());
        }
    }

    @Test
    void claimReportsTheReferenceWhenAPayloadLimitKeepsTheOmission() {
        assumeIntegration();
        try (FerricStoreClient client = connectJson()) {
            String run = suffix();
            Map<String, Object> payload = big("capped");
            String type = "java-big-capped-" + run;
            new QueueClient(client).queue(type).enqueue("doc-" + run, payload);

            List<FlowRecord> claimed =
                    client.claimDue(
                            ClaimDueOptions.builder(type, "java-big-capped-worker")
                                    .state("queued")
                                    .payloadMaxBytes(1_000)
                                    .limit(1)
                                    .build());

            assertEquals(1, claimed.size());
            FlowRecord record = claimed.get(0);
            assertTrue(record.payloadOmitted());
            assertNull(record.payload());
            assertNotNull(record.payloadRef());
            assertTrue(record.payloadSize() > 200_000);
            assertEquals(
                    List.of(payload),
                    client.valueMGet(List.of(record.payloadRef()), record.payloadSize()));
        }
    }
}
