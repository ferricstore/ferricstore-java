package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.connectRaw;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

final class FerricStoreIntegrationTest {
    private static final long QUERY_TIMEOUT_MS = 5_000;

    @Test
    void refusalsAreThrownAsTheirOwnTypes() {
        assumeIntegration();

        try (FerricStoreClient client = connectJson()) {
            String testId = suffix();
            String type = "java-sdk-errors-" + testId;
            String id = "java-sdk:errors:" + testId;
            client.create(CreateOptions.builder(id, type).state("queued").build());

            assertThrows(
                    FlowAlreadyExistsException.class,
                    () -> client.create(CreateOptions.builder(id, type).state("queued").build()));
            FlowRecord claimed =
                    client.claimDue(
                                    ClaimDueOptions.builder(type, "worker-a")
                                            .state("queued")
                                            .limit(1)
                                            .build())
                            .get(0);
            assertThrows(
                    StaleLeaseException.class,
                    () ->
                            client.complete(
                                    CompleteOptions.builder(
                                                    id, "not-the-lease", claimed.fencingToken())
                                            .partitionKey(claimed.partitionKey())
                                            .build()));
            assertThrows(
                    FlowNotFoundException.class,
                    () ->
                            client.complete(
                                    CompleteOptions.builder(
                                                    id + ":missing",
                                                    claimed.leaseToken(),
                                                    claimed.fencingToken())
                                            .partitionKey(claimed.partitionKey())
                                            .build()));
            java.util.concurrent.CompletionException later =
                    assertThrows(
                            java.util.concurrent.CompletionException.class,
                            () ->
                                    client.stepAsync(
                                                    new ClaimedItem(
                                                            id,
                                                            "not-the-lease",
                                                            claimed.fencingToken(),
                                                            claimed.partitionKey(),
                                                            claimed.type(),
                                                            claimed.state(),
                                                            claimed.runState(),
                                                            null,
                                                            Map.of()),
                                                    "step",
                                                    () ->
                                                            java.util.concurrent.CompletableFuture
                                                                    .completedFuture("unreachable"),
                                                    "next")
                                            .join());
            assertInstanceOf(StaleLeaseException.class, later.getCause());
        }
    }

    @Test
    void homogeneousFlowCreatePipelinePreservesAbsentAndBinaryPayloads() {
        assumeIntegration();

        try (FerricStoreClient client = connectRaw()) {
            String testId = suffix();
            String type = "java-sdk-pipeline-create-" + testId;
            String absentId = "java-sdk:pipeline:create:" + testId + ":absent";
            String binaryId = "java-sdk:pipeline:create:" + testId + ":binary";
            String duplicateId = "java-sdk:pipeline:create:" + testId + ":duplicate";
            byte[] binaryPayload = {0, (byte) 0xff, 1};
            long now = System.currentTimeMillis();

            assertEquals(
                    2,
                    client.pipeline(
                                    List.of(
                                            flowCreateCommand(absentId, type, now, null),
                                            flowCreateCommand(binaryId, type, now, binaryPayload)))
                            .size());

            FlowRecord absent = client.get(absentId, null);
            FlowRecord binary = client.get(binaryId, null);
            assertNotNull(absent);
            assertNotNull(binary);
            assertNull(absent.payload());
            assertNull(absent.raw().get("payload_ref"));
            Object binaryPayloadRef = binary.raw().get("payload_ref");
            assertNotNull(binaryPayloadRef);
            assertArrayEquals(
                    binaryPayload,
                    (byte[]) client.valueMGet(List.of(text(binaryPayloadRef))).get(0));

            assertThrows(
                    FerricStoreException.class,
                    () ->
                            client.pipeline(
                                    List.of(
                                            flowCreateCommand(duplicateId, type, now, null),
                                            flowCreateCommand(duplicateId, type, now, null))));
        }
    }

    @Test
    void blockingPipelineRunsItsCommandsInOrderAndGoesOnAfterARefusedOne() {
        assumeIntegration();

        try (FerricStoreClient client = connectRaw()) {
            String testId = suffix();
            String type = "java-sdk-pipeline-order-" + testId;
            String first = "java-sdk:pipeline:order:" + testId + ":first";
            String second = "java-sdk:pipeline:order:" + testId + ":second";
            long now = System.currentTimeMillis();

            List<Object> answers =
                    client.pipeline(
                            List.of(
                                    List.of("FLOW.GET", first),
                                    flowCreateCommand(first, type, now, null),
                                    List.of("FLOW.GET", first)));

            assertEquals(3, answers.size());
            assertNull(answers.get(0));
            assertNotNull(answers.get(2));

            assertThrows(
                    FlowAlreadyExistsException.class,
                    () ->
                            client.pipeline(
                                    List.of(
                                            List.of("FLOW.GET", first),
                                            flowCreateCommand(first, type, now, null),
                                            flowCreateCommand(second, type, now, null))));
            assertNotNull(client.get(second, null));
        }
    }

    @Test
    void flowRoundTripAgainstLocalServer() {
        assumeIntegration();

        try (FerricStoreClient client = connectJson()) {
            String suffix = suffix();

            String id = "it-flow-" + suffix;
            String partition = "it-partition-" + suffix;
            client.create(
                    CreateOptions.builder(id, "it_order")
                            .state("created")
                            .partitionKey(partition)
                            .payload(Map.of("amount", 42))
                            .idempotent(true)
                            .build());

            ClaimedItem job = claimOne(client, "it_order", "created", partition, "it-worker");
            client.complete(
                    CompleteOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
                            .partitionKey(partition)
                            .result(Map.of("ok", true))
                            .ttlMs(60_000)
                            .build());

            FlowRecord completed = client.get(id, partition);
            assertNotNull(completed);
            assertEquals("completed", completed.state());
        }
    }

    @Test
    void pingAndCapabilitiesRoundTripAgainstLocalServer() {
        assumeIntegration();

        try (FerricStoreClient client = connectJson()) {
            assertEquals("PONG", text(client.command("PING")));
            assertNotNull(client.command("FERRICSTORE.CAPABILITIES"));
        }
    }

    @Test
    void flowStateMachineAndRepairSurfaceRoundTripAgainstLocalServer() {
        assumeIntegration();

        try (FerricStoreClient client = connectJson()) {
            String suffix = suffix();
            String type = "java-sdk-flow-" + suffix;
            long now = System.currentTimeMillis();

            Object valueResponse =
                    client.valuePut(
                            Map.of("shared", true),
                            null,
                            null,
                            "java-sdk:value:" + suffix,
                            60_000L);
            assertNotNull(valueResponse);
            Object valueRef = field(valueResponse, "ref");
            assertNotNull(valueRef);
            assertEquals(
                    List.of(Map.of("shared", true)), client.valueMGet(List.of(text(valueRef))));

            String signalId = "java-sdk:signal:" + suffix;
            String signalPartition = signalId + ":partition";
            client.create(
                    CreateOptions.builder(signalId, type)
                            .state("created")
                            .partitionKey(signalPartition)
                            .payload(Map.of("step", "created"))
                            .attribute("tenant", "acme")
                            .stateMeta("source", "java-sdk")
                            .idempotent(true)
                            .build());
            assertNotNull(
                    client.signal(
                            signalId,
                            "approve",
                            "approved",
                            signalPartition,
                            Map.of(),
                            List.of("created")));
            FlowRecord signaled = client.get(signalId, signalPartition);
            assertNotNull(signaled);
            assertEquals("approved", signaled.state());
            assertEquals("acme", text(signaled.attributes().get("tenant")));
            assertNotNull(signaled.stateMeta().get("created"));

            assertBatchFlowCommands(client, type, suffix, now);
            assertSingleMutationCommands(client, type, suffix, now);
            assertManyMutationCommands(client, type, suffix, now);
            assertRepairIndexAndRewindCommands(client, type, suffix, now);

            assertEventuallyContains(
                    () -> client.list(type, "approved", signalPartition, 100), signalId);
            assertNotNull(client.flowInfo(type));
            assertFalse(
                    client.history(
                                    signalId,
                                    HistoryOptions.builder()
                                            .partitionKey(signalPartition)
                                            .count(5)
                                            .values(true)
                                            .payloadMaxBytes(65_536)
                                            .build())
                            .isEmpty());
            assertNotNull(client.retentionCleanup(10, null));
        }
    }

    @Test
    void flowAdministrationAndGovernanceRoundTripAgainstLocalServer() {
        assumeIntegration();

        try (FerricStoreClient client = connectJson()) {
            String suffix = suffix();
            String type = "java-sdk-admin-" + suffix;
            String partition = "java-sdk:admin:" + suffix + ":partition";
            long now = System.currentTimeMillis();

            assertFlowInsights(client, type, partition, suffix, now);
            assertFlowSteps(client, type, partition, suffix, now);
            assertFlowSchedules(client, type, partition, suffix, now);
            assertFlowGovernance(client, type, suffix, now);
            assertNotNull(client.flowInsights().queryIndexes());
        }
    }

    @Test
    void rawPolicyCommandPreservesTextualNumericOptions() {
        assumeIntegration();

        try (FerricStoreClient client = connectJson()) {
            String type = "java-sdk:policy-raw-values:" + suffix();
            assertNotNull(
                    client.command(
                            List.of(
                                    "FLOW.POLICY.SET",
                                    type,
                                    "EXPECTED_GENERATION",
                                    bytes("0"),
                                    "REPLACE",
                                    "true",
                                    "MAX_ACTIVE_MS",
                                    bytes("30000"),
                                    "MAX_RETRIES",
                                    "2",
                                    "BACKOFF",
                                    bytes("fixed"),
                                    "BASE_MS",
                                    "100",
                                    "MAX_MS",
                                    bytes("1000"),
                                    "JITTER_PCT",
                                    "0",
                                    "EXHAUSTED_TO",
                                    "failed",
                                    "RETENTION_TTL_MS",
                                    bytes("60000"),
                                    "HISTORY_MAX_EVENTS",
                                    "25")));

            Map<String, Object> policy = Resp.parseKv(client.policyGet(type, null));
            assertEquals(2L, Resp.number(Resp.map(policy.get("retry")).get("max_retries")));
            assertEquals(30_000L, Resp.number(policy.get("max_active_ms")));
            assertEquals(60_000L, Resp.number(Resp.map(policy.get("retention")).get("ttl_ms")));
        }
    }

    @Test
    void queueAndWorkflowWrappersRoundTripAgainstLocalServer() {
        assumeIntegration();

        try (FerricStoreClient client = connectJson()) {
            String suffix = suffix();

            String queueType = "java-sdk-queue-" + suffix;
            Queue queue = new QueueClient(client).queue(queueType);
            queue.enqueue("java-sdk:queue:" + suffix, Map.of("step", "queued"));
            QueueWorkerResult queueResult =
                    queue.worker("java-sdk-queue-worker")
                            .batchSize(1)
                            .runOnce(
                                    job -> {
                                        assertEquals(Map.of("step", "queued"), job.payload());
                                        return Map.of("ok", true);
                                    });
            assertEquals(new QueueWorkerResult(1, 1, 0, 0), queueResult);

            String workflowType = "java-sdk-workflow-" + suffix;
            Workflow workflow =
                    new WorkflowClient(client)
                            .workflow(workflowType, "received")
                            .state("received", ctx -> Outcomes.transition("validated"))
                            .state(
                                    "validated",
                                    ctx -> Outcomes.complete(Map.of("id", ctx.id(), "done", true)));
            String workflowId = "java-sdk:workflow:" + suffix;
            workflow.start(workflowId, Map.of("order", suffix));
            assertEquals(
                    1,
                    workflow.worker("java-sdk-workflow-worker", List.of("received"))
                            .batchSize(1)
                            .runOnce());
            assertEquals(
                    1,
                    workflow.worker("java-sdk-workflow-worker", List.of("validated"))
                            .batchSize(1)
                            .runOnce());
            FlowRecord completed = client.get(workflowId, null);
            assertNotNull(completed);
            assertEquals("completed", completed.state());
        }
    }

    @Test
    void everyCataloguedFlowCommandIsRecognizedByTheSelectedTransport() {
        assumeIntegration();

        try (FerricStoreClient client = connectRaw()) {
            List<String> rejected = new ArrayList<>();
            for (FlowCommand command : FlowCommand.values()) {
                try {
                    client.command(command);
                } catch (FerricStoreException error) {
                    String message = String.valueOf(error.getMessage()).toLowerCase(Locale.ROOT);
                    if (message.contains("unknown command")
                            || message.contains("unsupported over stateless http")
                            || message.contains("unsupported_command")) {
                        rejected.add(command.wireName() + ": " + error.getMessage());
                    }
                }
            }
            assertTrue(rejected.isEmpty(), () -> "transport rejected Flow commands: " + rejected);
        }
    }

    private static List<Object> flowCreateCommand(
            String id, String type, long now, byte[] payload) {
        List<Object> command =
                new ArrayList<>(
                        List.of("FLOW.CREATE", id, "TYPE", type, "STATE", "queued", "NOW", now));
        if (payload != null) {
            command.add("PAYLOAD");
            command.add(payload);
        }
        command.add("RUN_AT");
        command.add(now);
        command.add("PRIORITY");
        command.add(0);
        return command;
    }

    private static void assertBatchFlowCommands(
            FerricStoreClient client, String type, String suffix, long now) {
        String partition = "java-sdk:batch:" + suffix + ":partition";
        client.createMany(
                CreateManyOptions.builder(
                                type,
                                List.of(
                                        new CreateItem(
                                                "java-sdk:batch:" + suffix + ":a", Map.of("n", 1)),
                                        new CreateItem(
                                                "java-sdk:batch:" + suffix + ":b", Map.of("n", 2))))
                        .partitionKey(partition)
                        .state("batch")
                        .nowMs(now)
                        .runAtMs(now)
                        .idempotent(true)
                        .build());
        List<ClaimedItem> jobs =
                client.claimJobs(
                        ClaimDueOptions.builder(type, "java-sdk-batch-worker")
                                .state("batch")
                                .partitionKey(partition)
                                .limit(2)
                                .nowMs(now)
                                .build());
        assertEquals(2, jobs.size());
    }

    private static void assertFlowInsights(
            FerricStoreClient client, String type, String partition, String suffix, long now) {
        assertNotNull(
                client.installPolicy(
                        type,
                        FlowPolicyOptions.builder()
                                .indexedAttribute("tenant")
                                .indexedStateMeta("version")
                                .retentionTtlMs(60_000L)
                                .retry(new RetryPolicy(2, "fixed", 10L, 100L, 0, "failed"))
                                .statePolicy(
                                        "claim-attributes",
                                        FlowStatePolicy.fifo(
                                                new RetryPolicy(
                                                        4,
                                                        "exponential",
                                                        20L,
                                                        200L,
                                                        5,
                                                        "review-failed")))
                                .build()));
        Map<String, Object> policy = Resp.parseKv(client.policyGet(type, null));
        Map<String, Object> retry = Resp.map(policy.get("retry"));
        assertEquals(2L, Resp.number(retry.get("max_retries")));
        assertEquals("failed", text(retry.get("exhausted_to")));
        Map<String, Object> typeBackoff = Resp.map(retry.get("backoff"));
        assertEquals("fixed", text(typeBackoff.get("kind")));
        assertEquals(10L, Resp.number(typeBackoff.get("base_ms")));
        Map<String, Object> retention = Resp.map(policy.get("retention"));
        assertEquals(60_000L, Resp.number(retention.get("ttl_ms")));
        Map<String, Object> statePolicy = Resp.parseKv(client.policyGet(type, "claim-attributes"));
        Map<String, Object> stateRetry = Resp.map(statePolicy.get("retry"));
        assertEquals(4L, Resp.number(stateRetry.get("max_retries")));
        assertEquals("review-failed", text(stateRetry.get("exhausted_to")));
        assertEquals("exponential", text(Resp.map(stateRetry.get("backoff")).get("kind")));

        String id = "java-sdk:admin:attributes:" + suffix;
        assertNotNull(
                client.create(
                        CreateOptions.builder(id, type)
                                .state("attributes")
                                .partitionKey(partition)
                                .attribute("tenant", "acme")
                                .stateMeta("version", "1")
                                .nowMs(now)
                                .runAtMs(now)
                                .idempotent(true)
                                .build()));

        assertEventuallyContains(() -> client.list(type, "attributes", partition, 20), id);
        assertNotNull(
                client.flowInsights()
                        .stats(
                                type,
                                FlowInsights.StatsOptions.builder()
                                        .state("attributes")
                                        .partitionKey(partition)
                                        .attribute("tenant", "acme")
                                        .consistentProjection(true)
                                        .build()));
        assertNotNull(
                client.flowInsights()
                        .attributes(
                                type,
                                FlowInsights.ReadOptions.builder()
                                        .state("attributes")
                                        .partitionKey(partition)
                                        .consistentProjection(true)
                                        .build()));
        assertNotNull(
                client.flowInsights()
                        .attributeValues(
                                type,
                                "tenant",
                                FlowInsights.ReadOptions.builder()
                                        .state("attributes")
                                        .partitionKey(partition)
                                        .consistentProjection(true)
                                        .build()));

        String claimId = "java-sdk:admin:claim-attributes:" + suffix;
        client.create(
                CreateOptions.builder(claimId, type)
                        .state("claim-attributes")
                        .partitionKey(partition)
                        .attribute("tenant", "acme")
                        .nowMs(now)
                        .runAtMs(now)
                        .build());
        List<ClaimedItem> claimed =
                client.claimJobs(
                        ClaimDueOptions.builder(type, "java-sdk-attribute-worker")
                                .state("claim-attributes")
                                .partitionKey(partition)
                                .includeAttributes(true)
                                .nowMs(now)
                                .build());
        assertEquals(1, claimed.size());
        assertEquals("acme", text(claimed.get(0).attributes().get("tenant")));
    }

    @SuppressWarnings("deprecation")
    private static void assertFlowSteps(
            FerricStoreClient client, String type, String partition, String suffix, long now) {
        String id = "java-sdk:admin:step:" + suffix;
        FlowRecord started =
                client.startAndClaim(
                        StartAndClaimOptions.builder(id, type, "step-a", "java-sdk-step-worker")
                                .partitionKey(partition)
                                .payload(Map.of("step", "a"))
                                .nowMs(now)
                                .build());
        assertNotNull(started);

        ClaimedItem continued =
                (ClaimedItem)
                        client.flowSteps()
                                .continueStep(
                                        FlowSteps.ContinueOptions.builder(
                                                        started.id(),
                                                        started.leaseToken(),
                                                        started.fencingToken(),
                                                        "step-a",
                                                        "step-b")
                                                .partitionKey(partition)
                                                .worker("java-sdk-step-worker")
                                                .payload(Map.of("step", "b"))
                                                .returnJob(true)
                                                .nowMs(now + 1)
                                                .build());
        assertEquals(id, continued.id());
        assertNotNull(
                client.complete(
                        CompleteOptions.builder(
                                        continued.id(),
                                        continued.leaseToken(),
                                        continued.fencingToken())
                                .partitionKey(partition)
                                .result(Map.of("done", true))
                                .nowMs(now + 2)
                                .build()));

        assertNotNull(
                client.flowSteps()
                        .runMany(
                                FlowSteps.RunManyOptions.builder(
                                                type,
                                                List.of(
                                                        new FlowSteps.RunItem(
                                                                "java-sdk:admin:run-many:" + suffix,
                                                                partition)))
                                        .states(List.of("queued", "done"))
                                        .worker("java-sdk-run-many-worker")
                                        .nowMs(now)
                                        .result(Map.of("done", true))
                                        .build()));
    }

    private static void assertFlowSchedules(
            FerricStoreClient client, String type, String partition, String suffix, long now) {
        FlowSchedules schedules = client.flowSchedules();
        String scheduleId = "java-sdk:admin:schedule:" + suffix;
        Map<String, Object> target =
                Map.of(
                        "id",
                        "java-sdk:admin:scheduled:" + suffix,
                        "type",
                        type,
                        "state",
                        "scheduled",
                        "partition_key",
                        partition,
                        "payload",
                        Map.of("scheduled", true));
        assertNotNull(
                schedules.create(
                        scheduleId,
                        FlowSchedules.CreateOptions.builder(target)
                                .kind("one_shot")
                                .atMs(now + 60_000)
                                .overwrite(true)
                                .nowMs(now)
                                .build()));
        assertNotNull(schedules.get(scheduleId));
        assertNotNull(schedules.pause(scheduleId, now + 1));
        assertNotNull(schedules.resume(scheduleId, now + 2));
        assertNotNull(schedules.list(FlowSchedules.ListOptions.builder().count(10).build()));

        String deleteId = scheduleId + ":delete";
        assertNotNull(
                schedules.create(
                        deleteId,
                        FlowSchedules.CreateOptions.builder(
                                        Map.of(
                                                "id",
                                                "java-sdk:admin:scheduled-delete:" + suffix,
                                                "type",
                                                type,
                                                "state",
                                                "scheduled",
                                                "partition_key",
                                                partition))
                                .kind("one_shot")
                                .atMs(now + 120_000)
                                .overwrite(true)
                                .nowMs(now)
                                .build()));
        schedules.delete(deleteId, now + 3);
        assertNotNull(schedules.fire(scheduleId, null, now + 3));
        assertNotNull(
                schedules.fireDue(
                        FlowSchedules.FireDueOptions.builder()
                                .nowMs(now + 4)
                                .worker("java-sdk-scheduler")
                                .limit(10)
                                .build()));
    }

    private static void assertFlowGovernance(
            FerricStoreClient client, String type, String suffix, long now) {
        ClaimedFlow flow =
                createAndClaim(client, type, suffix, "governance", "governance", now, 30_000);
        String id = flow.id();
        String partition = flow.partitionKey();
        ClaimedItem job = flow.job();

        EffectReserveOptions reserve =
                EffectReserveOptions.builder(job.leaseToken(), job.fencingToken())
                        .partitionKey(partition)
                        .operationDigest("sha256:email")
                        .idempotencyKey("java-sdk:admin:effect:" + suffix)
                        .nowMs(now + 10)
                        .build();
        assertNotNull(client.effectReserve(id, "email", "email.send", reserve));
        assertNotNull(
                client.effectConfirm(
                        id,
                        "email",
                        EffectStatusOptions.builder()
                                .partitionKey(partition)
                                .lease(job.leaseToken(), job.fencingToken())
                                .externalId("mail-1")
                                .latencyMs(12)
                                .nowMs(now + 11)
                                .build()));
        assertNotNull(client.effectGet(id, "email", partition));

        assertNotNull(
                client.effectReserve(
                        id,
                        "push",
                        "push.send",
                        EffectReserveOptions.builder(job.leaseToken(), job.fencingToken())
                                .partitionKey(partition)
                                .operationDigest("sha256:push")
                                .idempotencyKey("java-sdk:admin:push:" + suffix)
                                .nowMs(now + 12)
                                .build()));
        assertNotNull(
                client.effectCompensate(
                        id,
                        "push",
                        EffectStatusOptions.builder()
                                .partitionKey(partition)
                                .lease(job.leaseToken(), job.fencingToken())
                                .reason("rollback")
                                .nowMs(now + 13)
                                .build()));

        assertNotNull(
                client.effectReserve(
                        id,
                        "sms",
                        "sms.send",
                        EffectReserveOptions.builder(job.leaseToken(), job.fencingToken())
                                .partitionKey(partition)
                                .operationDigest("sha256:sms")
                                .idempotencyKey("java-sdk:admin:sms:" + suffix)
                                .nowMs(now + 14)
                                .build()));
        assertNotNull(
                client.effectFail(
                        id,
                        "sms",
                        EffectStatusOptions.builder()
                                .partitionKey(partition)
                                .lease(job.leaseToken(), job.fencingToken())
                                .error("provider-error")
                                .latencyMs(20)
                                .nowMs(now + 15)
                                .build()));

        FlowGovernance governance = client.flowGovernance();
        assertNotNull(
                governance.ledger(
                        id,
                        FlowGovernance.LedgerOptions.builder()
                                .partitionKey(partition)
                                .limit(20)
                                .build()));
        String approvalScope = "java-sdk:approval:" + suffix;
        String approvalId = "java-sdk:admin:approval:" + suffix;
        assertNotNull(
                governance.approvalRequest(
                        approvalId,
                        FlowGovernance.ApprovalRequestOptions.builder(id, approvalScope)
                                .reason("manual check")
                                .requestedBy("integration")
                                .assignees(List.of("ops"))
                                .nowMs(now + 16)
                                .build()));
        assertNotNull(governance.approvalGet(approvalId));
        assertNotNull(
                governance.approvalList(
                        FlowGovernance.ApprovalListOptions.builder()
                                .scope(approvalScope)
                                .limit(10)
                                .build()));
        assertNotNull(governance.approvalApprove(approvalId, "ops", "ok", now + 17));

        String rejectedId = approvalId + ":rejected";
        assertNotNull(
                governance.approvalRequest(
                        rejectedId,
                        FlowGovernance.ApprovalRequestOptions.builder(id, approvalScope)
                                .reason("manual reject")
                                .requestedBy("integration")
                                .nowMs(now + 18)
                                .build()));
        assertNotNull(governance.approvalReject(rejectedId, "ops", "no", now + 19));

        String circuitScope = "java-sdk:circuit:" + suffix;
        assertNotNull(
                governance.circuitOpen(
                        circuitScope,
                        FlowGovernance.CircuitOpenOptions.builder()
                                .openMs(1_000)
                                .nowMs(now + 20)
                                .build()));
        assertNotNull(governance.circuitGet(circuitScope));
        assertNotNull(governance.circuitClose(circuitScope, now + 21));

        String budgetScope = "java-sdk:budget:" + suffix;
        String commitReservation = "java-sdk:reservation:" + suffix + ":commit";
        assertNotNull(
                governance.budgetReserve(
                        budgetScope,
                        5,
                        FlowGovernance.BudgetReserveOptions.builder()
                                .limit(100)
                                .windowMs(60_000)
                                .reservationId(commitReservation)
                                .nowMs(now + 22)
                                .build()));
        assertNotNull(
                governance.budgetCommit(
                        budgetScope, commitReservation, 4, Map.of("tokens", 4), now + 23));
        String releaseReservation = "java-sdk:reservation:" + suffix + ":release";
        assertNotNull(
                governance.budgetReserve(
                        budgetScope,
                        3,
                        FlowGovernance.BudgetReserveOptions.builder()
                                .limit(100)
                                .windowMs(60_000)
                                .reservationId(releaseReservation)
                                .nowMs(now + 24)
                                .build()));
        assertNotNull(governance.budgetRelease(budgetScope, releaseReservation, now + 25));
        assertNotNull(governance.budgetGet(budgetScope));
        assertNotNull(
                governance.budgetList(
                        FlowGovernance.FilterOptions.builder()
                                .scope(budgetScope)
                                .limit(10)
                                .build()));

        String limitScope = "java-sdk:limit:" + suffix;
        assertNotNull(governance.limitLease(limitScope, 0, 5, 30_000, 10L, now + 26));
        Map<String, Object> spent = governance.limitSpend(limitScope, 0, 2, now + 27);
        List<String> reservationIds =
                list(field(spent, "reservation_ids")).stream()
                        .map(FerricStoreIntegrationTest::text)
                        .toList();
        assertEquals(2, reservationIds.size());
        assertNotNull(governance.limitRelease(limitScope, 0, reservationIds, now + 28));
        assertNotNull(governance.limitGet(limitScope, now + 29));
        assertNotNull(
                governance.limitList(
                        FlowGovernance.FilterOptions.builder()
                                .scope(limitScope)
                                .limit(10)
                                .nowMs(now + 30)
                                .build()));
        assertNotNull(
                governance.overview(
                        FlowGovernance.ApprovalListOptions.builder().limit(10).build()));
    }

    private static void assertSingleMutationCommands(
            FerricStoreClient client, String type, String suffix, long now) {
        ClaimedFlow transition =
                createAndClaim(client, type, suffix, "transition", "queued", now, 30_000);
        assertNotNull(
                client.extendLease(
                        transition.job().id(),
                        transition.job().leaseToken(),
                        transition.job().fencingToken(),
                        30_000,
                        transition.partitionKey()));
        assertNotNull(
                client.transition(
                        TransitionOptions.builder(
                                        transition.id(),
                                        transition.job().state(),
                                        "ready",
                                        transition.job().leaseToken(),
                                        transition.job().fencingToken())
                                .partitionKey(transition.partitionKey())
                                .payload(Map.of("step", "ready"))
                                .mutationFields(
                                        FlowMutationFields.builder()
                                                .attributeMerge("stage", "ready")
                                                .stateMeta("attempt", 1)
                                                .build())
                                .build()));
        FlowRecord transitioned = client.get(transition.id(), transition.partitionKey());
        assertEquals("ready", text(transitioned.attributes().get("stage")));
        assertNotNull(transitioned.stateMeta().get("ready"));
        ClaimedItem ready =
                claimOne(client, type, "ready", transition.partitionKey(), "java-sdk-ready-worker");
        assertNotNull(
                client.complete(
                        CompleteOptions.builder(
                                        ready.id(), ready.leaseToken(), ready.fencingToken())
                                .partitionKey(ready.partitionKey())
                                .result(Map.of("ok", true))
                                .build()));

        ClaimedFlow retry = createAndClaim(client, type, suffix, "retry", "queued", now, 30_000);
        assertNotNull(
                client.retry(
                        RetryOptions.builder(
                                        retry.id(),
                                        retry.job().leaseToken(),
                                        retry.job().fencingToken())
                                .partitionKey(retry.partitionKey())
                                .error(Map.of("retry", true))
                                .runAtMs(now)
                                .nowMs(now)
                                .build()));
        ClaimedItem retried =
                claimOne(client, type, "queued", retry.partitionKey(), "java-sdk-retry-worker");
        assertNotNull(
                client.complete(
                        CompleteOptions.builder(
                                        retried.id(), retried.leaseToken(), retried.fencingToken())
                                .partitionKey(retried.partitionKey())
                                .build()));

        ClaimedFlow failed = createAndClaim(client, type, suffix, "fail", "queued", now, 30_000);
        assertNotNull(
                client.fail(
                        FailOptions.builder(
                                        failed.id(),
                                        failed.job().leaseToken(),
                                        failed.job().fencingToken())
                                .partitionKey(failed.partitionKey())
                                .error(Map.of("failed", true))
                                .build()));
        assertEquals("failed", client.get(failed.id(), failed.partitionKey()).state());
        assertEventuallyContains(
                () -> client.failures(type, failed.partitionKey(), 20), failed.id());

        ClaimedFlow cancelled =
                createAndClaim(client, type, suffix, "cancel", "queued", now, 30_000);
        assertNotNull(
                client.cancel(
                        CancelOptions.builder(cancelled.id(), cancelled.job().fencingToken())
                                .leaseToken(cancelled.job().leaseToken())
                                .partitionKey(cancelled.partitionKey())
                                .reason(Map.of("cancelled", true))
                                .build()));
        assertEquals("cancelled", client.get(cancelled.id(), cancelled.partitionKey()).state());
        assertEventuallyContains(
                () -> client.terminals(type, null, cancelled.partitionKey(), 50), cancelled.id());
    }

    private static void assertManyMutationCommands(
            FerricStoreClient client, String type, String suffix, long now) {
        String transitionPartition = "java-sdk:many:" + suffix + ":partition";
        client.createMany(
                CreateManyOptions.builder(
                                type,
                                List.of(
                                        new CreateItem("java-sdk:many:" + suffix + ":a", Map.of()),
                                        new CreateItem("java-sdk:many:" + suffix + ":b", Map.of())))
                        .partitionKey(transitionPartition)
                        .state("many-transition")
                        .nowMs(now)
                        .runAtMs(now)
                        .build());
        List<ClaimedItem> manyJobs =
                claimMany(client, type, "many-transition", transitionPartition, now, 2);
        assertTrue(
                ok(
                        client.transitionMany(
                                TransitionManyOptions.builder(
                                                manyJobs.get(0).state(),
                                                "many-complete",
                                                manyJobs.stream()
                                                        .map(FerricStoreIntegrationTest::fenced)
                                                        .toList())
                                        .partitionKey(transitionPartition)
                                        .nowMs(now)
                                        .returnOkOnSuccess(true)
                                        .build())));
        List<ClaimedItem> completeJobs =
                claimMany(client, type, "many-complete", transitionPartition, now + 1, 2);
        assertEquals(2, completeJobs.size());

        String retryPartition = "java-sdk:retry-many:" + suffix + ":partition";
        createManyState(client, type, retryPartition, "retry-many", suffix, "retry-many", now);
        List<ClaimedItem> retryJobs = claimMany(client, type, "retry-many", retryPartition, now, 2);
        assertNotNull(
                client.retryMany(
                        RetryManyOptions.builder(retryJobs)
                                .partitionKey(retryPartition)
                                .error(Map.of("retry", "many"))
                                .runAtMs(now)
                                .nowMs(now)
                                .build()));
        List<ClaimedItem> retryAgain =
                claimMany(client, type, "retry-many", retryPartition, now + 1, 2);
        assertNotNull(
                client.failMany(
                        FailManyOptions.builder(retryAgain)
                                .partitionKey(retryPartition)
                                .error(Map.of("done", true))
                                .build()));
    }

    private static void assertRepairIndexAndRewindCommands(
            FerricStoreClient client, String type, String suffix, long now) {
        String reclaimId = "java-sdk:reclaim:" + suffix;
        String reclaimPartition = reclaimId + ":partition";
        client.create(
                CreateOptions.builder(reclaimId, type)
                        .state("reclaim")
                        .partitionKey(reclaimPartition)
                        .nowMs(1_000)
                        .runAtMs(1_000)
                        .build());
        claimOneAt(
                client, type, "reclaim", reclaimPartition, "java-sdk-reclaim-initial", 1_000, 10);
        List<ClaimedItem> reclaimed =
                client.reclaimJobs(
                        ClaimDueOptions.builder(type, "java-sdk-reclaim-worker")
                                .partitionKey(reclaimPartition)
                                .limit(1)
                                .nowMs(2_000)
                                .leaseMs(30_000)
                                .build());
        assertEquals(1, reclaimed.size());
        ClaimedItem reclaimedJob = reclaimed.get(0);
        assertNotNull(
                client.complete(
                        CompleteOptions.builder(
                                        reclaimedJob.id(),
                                        reclaimedJob.leaseToken(),
                                        reclaimedJob.fencingToken())
                                .partitionKey(reclaimedJob.partitionKey())
                                .build()));

        String stuckId = "java-sdk:stuck:" + suffix;
        String stuckPartition = stuckId + ":partition";
        client.create(
                CreateOptions.builder(stuckId, type)
                        .state("stuck")
                        .partitionKey(stuckPartition)
                        .nowMs(1_000)
                        .runAtMs(1_000)
                        .build());
        ClaimedItem stuck =
                claimOneAt(
                        client,
                        type,
                        "stuck",
                        stuckPartition,
                        "java-sdk-stuck-worker",
                        1_000,
                        60_000);
        assertEventuallyContains(
                () -> client.stuck(type, stuckPartition, 10, 1L, 120_000L), stuckId);
        assertNotNull(
                client.complete(
                        CompleteOptions.builder(
                                        stuck.id(), stuck.leaseToken(), stuck.fencingToken())
                                .partitionKey(stuck.partitionKey())
                                .build()));

        String parentId = "java-sdk:parent:" + suffix;
        String parentPartition = parentId + ":partition";
        client.create(
                CreateOptions.builder(parentId, type)
                        .state("dispatch")
                        .partitionKey(parentPartition)
                        .rootFlowId("root:" + suffix)
                        .correlationId("corr:" + suffix)
                        .idempotent(true)
                        .build());
        FlowRecord parent = client.get(parentId, parentPartition);
        assertNotNull(parent);
        assertNotNull(
                client.spawnChildren(
                        SpawnChildrenOptions.builder(
                                        parentId,
                                        List.of(
                                                new ChildSpec(
                                                        "java-sdk:child:" + suffix + ":a",
                                                        type,
                                                        Map.of("child", "a")),
                                                new ChildSpec(
                                                        "java-sdk:child:" + suffix + ":b",
                                                        type,
                                                        Map.of("child", "b"))))
                                .partitionKey(parentPartition)
                                .fencingToken(parent.fencingToken())
                                .groupId("fanout")
                                .waitMode("any")
                                .fromState("dispatch")
                                .waitState("waiting_children")
                                .success("children_done")
                                .failure("children_failed")
                                .build()));
        assertEventuallyNotEmpty(() -> client.byParent(parentId, parentPartition, 20));
        assertEventuallyNotEmpty(() -> client.byRoot("root:" + suffix, parentPartition, 20));
        assertEventuallyNotEmpty(() -> client.byCorrelation("corr:" + suffix, parentPartition, 20));

        ClaimedFlow rewind = createAndClaim(client, type, suffix, "rewind", "queued", now, 30_000);
        String createdEventId =
                eventId(client.history(rewind.id(), rewind.partitionKey(), 10).get(0));
        client.complete(
                CompleteOptions.builder(
                                rewind.job().id(),
                                rewind.job().leaseToken(),
                                rewind.job().fencingToken())
                        .partitionKey(rewind.job().partitionKey())
                        .build());
        FlowRecord rewound =
                (FlowRecord)
                        client.rewind(
                                rewind.id(),
                                createdEventId,
                                rewind.partitionKey(),
                                "completed",
                                now,
                                null,
                                null,
                                true);
        assertEquals("queued", rewound.state());
    }

    private static void createManyState(
            FerricStoreClient client,
            String type,
            String partition,
            String state,
            String suffix,
            String name,
            long now) {
        client.createMany(
                CreateManyOptions.builder(
                                type,
                                List.of(
                                        new CreateItem(
                                                "java-sdk:" + name + ":" + suffix + ":a", Map.of()),
                                        new CreateItem(
                                                "java-sdk:" + name + ":" + suffix + ":b",
                                                Map.of())))
                        .partitionKey(partition)
                        .state(state)
                        .nowMs(now)
                        .runAtMs(now)
                        .build());
    }

    private static ClaimedFlow createAndClaim(
            FerricStoreClient client,
            String type,
            String suffix,
            String name,
            String state,
            long now,
            long leaseMs) {
        String id = "java-sdk:" + name + ":" + suffix;
        String partition = id + ":partition";
        client.create(
                CreateOptions.builder(id, type)
                        .state(state)
                        .partitionKey(partition)
                        .payload(Map.of("name", name))
                        .nowMs(now)
                        .runAtMs(now)
                        .idempotent(true)
                        .build());
        return new ClaimedFlow(
                id,
                partition,
                claimOneAt(
                        client,
                        type,
                        state,
                        partition,
                        "java-sdk-" + name + "-worker",
                        now,
                        leaseMs));
    }

    private static void assertEventuallyContains(
            Supplier<List<FlowRecord>> records, String expectedId) {
        assertTrue(
                FlowQueryAwait.containing(records, expectedId, QUERY_TIMEOUT_MS).stream()
                        .anyMatch(record -> record.id().equals(expectedId)),
                () -> "query did not expose expected Flow " + expectedId);
    }

    private static void assertEventuallyNotEmpty(Supplier<List<FlowRecord>> records) {
        assertFalse(
                FlowQueryAwait.nonEmpty(records, QUERY_TIMEOUT_MS).isEmpty(),
                "query did not expose any matching Flows");
    }

    private static List<ClaimedItem> claimMany(
            FerricStoreClient client,
            String type,
            String state,
            String partition,
            long now,
            int limit) {
        List<ClaimedItem> jobs =
                client.claimJobs(
                        ClaimDueOptions.builder(type, "java-sdk-many-worker")
                                .state(state)
                                .partitionKey(partition)
                                .limit(limit)
                                .nowMs(now)
                                .build());
        assertEquals(limit, jobs.size());
        return jobs;
    }

    private static ClaimedItem claimOne(
            FerricStoreClient client, String type, String state, String partition, String worker) {
        return claimOneAt(client, type, state, partition, worker, 0, 30_000);
    }

    private static ClaimedItem claimOneAt(
            FerricStoreClient client,
            String type,
            String state,
            String partition,
            String worker,
            long now,
            long leaseMs) {
        ClaimDueOptions.Builder builder =
                ClaimDueOptions.builder(type, worker)
                        .state(state)
                        .partitionKey(partition)
                        .limit(1)
                        .leaseMs(leaseMs);
        if (now > 0) {
            builder.nowMs(now);
        }
        List<ClaimedItem> jobs = client.claimJobs(builder.build());
        assertEquals(1, jobs.size());
        return jobs.get(0);
    }

    private static FencedItem fenced(ClaimedItem job) {
        return new FencedItem(job.id(), job.fencingToken(), job.leaseToken(), job.partitionKey());
    }

    private static String eventId(Object event) {
        if (event instanceof List<?> list && !list.isEmpty()) {
            return text(list.get(0));
        }
        Object value = field(event, "event_id");
        if (value == null) {
            value = field(event, "id");
        }
        assertNotNull(value);
        return text(value);
    }

    private static Object field(Object source, String name) {
        if (source instanceof Map<?, ?> map) {
            Object value = map.get(name);
            return value == null ? map.get(name.getBytes(StandardCharsets.UTF_8)) : value;
        }
        return null;
    }

    private static List<Object> list(Object value) {
        return Resp.list(value);
    }

    private static long number(Object value) {
        return Resp.number(value);
    }

    private static boolean ok(Object value) {
        return CommandArgs.ok(value) || numberOrMinusOne(value) == 1;
    }

    private static long numberOrMinusOne(Object value) {
        try {
            return number(value);
        } catch (RuntimeException error) {
            return -1;
        }
    }

    private static String text(Object value) {
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return Resp.string(value);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private record ClaimedFlow(String id, String partitionKey, ClaimedItem job) {}
}
