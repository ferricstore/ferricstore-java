package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
final class FlowReleaseIntegrationTest {
    @Test
    void releasesOneClaimAndCountsIt() {
        try (FerricStoreClient client = connect()) {
            String type = "java-release-" + suffix();
            String id = create(client, type, "one");
            client.installPolicy(type, FlowPolicyOptions.builder().maxReleases(5).build());
            FlowRecord claimed = claim(client, type, 1).get(0);
            ReleaseOptions release =
                    ReleaseOptions.builder(id, claimed.leaseToken(), claimed.fencingToken())
                            .partitionKey(claimed.partitionKey())
                            .reason("deploy")
                            .build();

            client.release(release);
            client.release(release);

            FlowRecord released = client.get(id, claimed.partitionKey());
            assertEquals("queued", released.state());
            assertEquals(1, released.releases());
            assertEquals(id, claim(client, type, 1).get(0).id());
        }
    }

    @Test
    void releasesManyAndNamesTheRejectedItem() {
        try (FerricStoreClient client = connect()) {
            String type = "java-release-" + suffix();
            create(client, type, "one");
            create(client, type, "two");
            List<ClaimedItem> items =
                    claim(client, type, 2).stream().map(FlowReleaseIntegrationTest::item).toList();
            assertEquals(2, items.size());
            ClaimedItem stale =
                    new ClaimedItem(
                            items.get(1).id(),
                            "not-the-lease",
                            items.get(1).fencingToken(),
                            items.get(1).partitionKey());

            ReleaseManyResult result =
                    client.releaseMany(
                            ReleaseManyOptions.builder(List.of(items.get(0), stale))
                                    .independent(true)
                                    .reason("deploy")
                                    .build());

            assertEquals(1, result.released());
            assertEquals(1, result.failures().size());
            assertEquals(stale, result.failures().get(0).item());
            assertTrue(result.failures().get(0).message().contains("stale"));
        }
    }

    @Test
    void aHandlerReleasesWithADelay() {
        try (FerricStoreClient client = connect()) {
            String type = "java-release-" + suffix();
            create(client, type, "one");
            long later = System.currentTimeMillis() + 60_000;
            QueueWorker worker = new Queue(client, type, "queued").worker("w").batchSize(1);

            assertEquals(
                    new QueueWorkerResult(1, 0, 0, 0, 1),
                    worker.runOnce(job -> new ReleaseOutcome("wrong model", later)));
            assertEquals(List.of(), claim(client, type, 1));
        }
    }

    @Test
    void aDrainReleasesWhatStillRunsWithItsRenewedLease() throws Exception {
        ExecutorService threads = Executors.newSingleThreadExecutor();
        try (FerricStoreClient client = connect()) {
            String type = "java-release-" + suffix();
            String id = create(client, type, "one");
            create(client, type, "two");
            CountDownLatch stepped = new CountDownLatch(2);
            WorkflowWorkerSession session =
                    new Workflow(client, type, "queued")
                            .state(
                                    "queued",
                                    context -> {
                                        context.advance("queued");
                                        stepped.countDown();
                                        new CountDownLatch(1).await();
                                        return Outcomes.complete("never");
                                    })
                            .worker("w", List.of("queued"))
                            .batchSize(2)
                            .concurrency(2)
                            .openSession();
            Future<Integer> poll = threads.submit(session::runOnce);
            assertTrue(stepped.await(10, TimeUnit.SECONDS));

            assertEquals(
                    new WorkerDrainResult(2, true), session.drain(Duration.ofMillis(50), "deploy"));

            assertEquals(0, poll.get(10, TimeUnit.SECONDS));
            List<FlowRecord> again = claim(client, type, 2);
            assertEquals(2, again.size());
            FlowRecord one = again.stream().filter(job -> id.equals(job.id())).findFirst().get();
            assertEquals(1, client.get(id, one.partitionKey()).releases());
        } finally {
            threads.shutdownNow();
        }
    }

    private static FerricStoreClient connect() {
        assumeIntegration();
        FerricStoreClient client = connectJson();
        try {
            client.release(ReleaseOptions.builder("java-release-probe", "none", 0).build());
        } catch (FerricStoreException answer) {
            boolean unknown = String.valueOf(answer.getMessage()).contains("unknown command");
            if (unknown) {
                client.close();
            }
            assumeTrue(!unknown, "server has no FLOW.RELEASE");
        }
        return client;
    }

    private static String create(FerricStoreClient client, String type, String name) {
        String id = type + ":" + name;
        client.create(CreateOptions.builder(id, type).state("queued").build());
        return id;
    }

    private static List<FlowRecord> claim(FerricStoreClient client, String type, int limit) {
        return client.claimDue(
                ClaimDueOptions.builder(type, "claimer").state("queued").limit(limit).build());
    }

    private static ClaimedItem item(FlowRecord job) {
        return new ClaimedItem(job.id(), job.leaseToken(), job.fencingToken(), job.partitionKey());
    }
}
