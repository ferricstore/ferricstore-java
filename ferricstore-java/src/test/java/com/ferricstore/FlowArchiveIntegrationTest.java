package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.isHttpIntegration;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Live tests for ADR-068 S3 Flow archive against ferricstore2 v0.2.18: unconfigured node status,
 * full end-to-end MinIO S3 archive lifecycle (policy, pack, status, get, list, iterate, restore,
 * erase, clearArchive), and 3-node cluster follower reads.
 */
@Timeout(180)
final class FlowArchiveIntegrationTest {
    private static final String DEFAULT_MINIO_ENDPOINT = "http://127.0.0.1:55934";
    private final String runId = suffix();

    @BeforeEach
    void needsAServer() {
        assumeIntegration();
    }

    @Test
    void unconfiguredNodeReportsArchiveStatusConfiguredFalse() {
        try (FerricStoreClient client = connectJson()) {
            ArchiveStatus status = client.archiveStatus();
            assertNotNull(status);
            assertFalse(status.configured());
            assertNull(status.objects());

            // Setting an archive class on a node without an archive fails with a clear server error
            // (not FlowArchiveUnsupportedException, because the node IS v0.2.18!).
            FerricStoreException err =
                    assertThrows(
                            FerricStoreException.class,
                            () ->
                                    client.installPolicy(
                                            "no-archive-" + runId,
                                            FlowPolicyOptions.builder().archive("audit").build()));
            assertFalse(err instanceof FlowArchiveUnsupportedException, err::toString);
        }
    }

    @Test
    void endToEndMinioS3ArchiveLifecycleOverNativeTcp(@TempDir Path nodeDir) throws Exception {
        assumeFalse(isHttpIntegration());
        String binary = System.getenv("FERRICSTORE_BINARY");
        assumeTrue(
                binary != null && Files.isExecutable(Path.of(binary)),
                "set FERRICSTORE_BINARY to run live MinIO S3 archive test");
        String endpoint = System.getenv().getOrDefault("AWS_ENDPOINT_URL", DEFAULT_MINIO_ENDPOINT);
        assumeTrue(isMinioReachable(endpoint), "MinIO endpoint not reachable at " + endpoint);

        String archivePrefix = "s3://sdk-java/test-java-" + runId;
        String host = ClusterNodeTestSupport.loopbackHost();
        int port = ClusterNodeTestSupport.freePort();
        int httpPort = ClusterNodeTestSupport.freePort();
        Process proc =
                startArchiveNode(
                        binary, nodeDir, host, port, httpPort, endpoint, archivePrefix, null, 0, 0);
        try {
            waitReady(nodeDir.resolve("stdout.log"), proc);
            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://" + host + ":" + port, new JsonCodec())) {
                verifyFullArchiveLifecycle(client, "tcp");
            }
            verifyHttpArchiveLifecycle(host, httpPort, false);
            verifyHttpArchiveLifecycle(host, httpPort, true);
        } finally {
            proc.destroyForcibly();
            proc.waitFor(5, TimeUnit.SECONDS);
        }
    }

    private void verifyHttpArchiveLifecycle(String host, int httpPort, boolean compact)
            throws InterruptedException {
        HttpTransportOptions httpOpts =
                HttpTransportOptions.builder()
                        .username("default")
                        .password("")
                        .allowInsecureBasicAuthentication(true)
                        .compact(compact)
                        .build();
        try (FerricStoreClient httpClient =
                FerricStoreClient.connect(
                        "http://" + host + ":" + httpPort, new JsonCodec(), httpOpts)) {
            verifyFullArchiveLifecycle(httpClient, compact ? "http-msgpack" : "http-json");
        }
    }

    @Test
    void threeNodeClusterMinioS3ArchiveFollowerReadsAndLeaderWrites(@TempDir Path clusterDir)
            throws Exception {
        assumeFalse(isHttpIntegration());
        String binary = System.getenv("FERRICSTORE_BINARY");
        assumeTrue(
                binary != null && Files.isExecutable(Path.of(binary)),
                "set FERRICSTORE_BINARY to run 3-node cluster MinIO S3 archive test");
        String endpoint = System.getenv().getOrDefault("AWS_ENDPOINT_URL", DEFAULT_MINIO_ENDPOINT);
        assumeTrue(isMinioReachable(endpoint), "MinIO endpoint not reachable at " + endpoint);

        String loopback = ClusterNodeTestSupport.loopbackHost();
        int[] nativePorts = ClusterNodeTestSupport.freeThreePorts();
        int[] peerPorts = ClusterNodeTestSupport.freeThreePorts();
        String nodesArg = ClusterNodeTestSupport.clusterNodesArg(loopback, nativePorts, peerPorts);

        String archivePrefix = "s3://sdk-java/test-java-cluster-" + runId;
        List<Process> processes = new ArrayList<>();
        try {
            for (int i = 0; i < 3; i++) {
                Path nodeDir = clusterDir.resolve("node-" + (i + 1));
                processes.add(
                        startArchiveNode(
                                binary,
                                nodeDir,
                                loopback,
                                nativePorts[i],
                                0,
                                endpoint,
                                archivePrefix,
                                nodesArg,
                                peerPorts[i],
                                i + 1));
            }

            int leaderIdx = findClusterLeaderWithFormatUpgrade(loopback, nativePorts);
            assertTrue(leaderIdx >= 0, "cluster failed to elect a leader");
            int followerIdx = (leaderIdx + 1) % 3;

            try (FerricStoreClient leader =
                            FerricStoreClient.connect(
                                    "ferric://" + loopback + ":" + nativePorts[leaderIdx],
                                    new JsonCodec());
                    FerricStoreClient follower =
                            FerricStoreClient.connect(
                                    "ferric://" + loopback + ":" + nativePorts[followerIdx],
                                    new JsonCodec())) {
                String type = "cluster-inv-" + runId;
                String part = "acme-" + runId;
                String id = "c-inv-1-" + runId;

                leader.installPolicy(
                        type,
                        FlowPolicyOptions.builder().archive("audit").retentionTtlMs(100).build());

                leader.create(
                        CreateOptions.builder(id, type)
                                .partitionKey(part)
                                .payload(Map.of("total", 99))
                                .retentionTtlMs(100)
                                .build());
                List<ClaimedItem> claimed =
                        leader.claimJobs(
                                ClaimDueOptions.builder(type, "w1").partitionKey(part).build());
                assertEquals(1, claimed.size());
                leader.complete(
                        CompleteOptions.builder(
                                        id,
                                        claimed.get(0).leaseToken(),
                                        claimed.get(0).fencingToken())
                                .partitionKey(part)
                                .result(Map.of("status", "ok"))
                                .build());

                awaitArchived(leader, id, part);

                // ANY MEMBER (including FOLLOWER!) answers FLOW.ARCHIVE.GET and FLOW.ARCHIVE.LIST!
                ArchivedFlow fromFollower =
                        follower.archiveGet(
                                ArchiveGetOptions.builder(id)
                                        .partitionKey(part)
                                        .history(5)
                                        .build());
                assertNotNull(fromFollower, "follower must answer FLOW.ARCHIVE.GET");
                assertEquals(id, fromFollower.flow().id());
                assertEquals(Map.of("total", 99), fromFollower.flow().payload());
                assertEquals("audit", fromFollower.archive().className());

                ArchiveListPage pageFromFollower =
                        follower.archiveList(
                                ArchiveListOptions.builder(type).partitionKey(part).build());
                assertEquals(1, pageFromFollower.flows().size());
                assertEquals(id, pageFromFollower.flows().get(0).id());

                // Leader answers STATUS, RESTORE, ERASE!
                ArchiveStatus leaderStatus = leader.archiveStatus();
                assertTrue(leaderStatus.configured());

                // Verify follower routing on leader-only FLOW.ARCHIVE.STATUS (either forwards or
                // returns STATUS_REROUTE).
                try {
                    ArchiveStatus followerStatus = follower.archiveStatus();
                    assertTrue(followerStatus.configured());
                } catch (NativeServerException reroute) {
                    assertEquals(NativeProtocol.STATUS_REROUTE, reroute.status());
                }

                ArchivedFlow restored =
                        leader.archiveRestore(
                                ArchiveRestoreOptions.builder(id)
                                        .partitionKey(part)
                                        .retentionTtlMs(60_000)
                                        .build());
                assertEquals(id, restored.flow().id());
                assertNotNull(leader.get(id, part));

                ArchiveEraseResult erased =
                        leader.archiveErase(
                                ArchiveEraseOptions.builder(id).partitionKey(part).build());
                assertEquals(1L, erased.flows());
                assertEquals(1L, erased.packs());
                assertEquals(ArchiveEraseResult.NODE_FINISHED, erased.node());
                assertNull(
                        follower.archiveGet(
                                ArchiveGetOptions.builder(id).partitionKey(part).build()));
            }
        } finally {
            ClusterNodeTestSupport.destroyAll(processes);
        }
    }

    private void verifyFullArchiveLifecycle(FerricStoreClient client, String tag)
            throws InterruptedException {
        String type = "invoice-" + tag + "-" + runId;
        String part = "acme-" + tag + "-" + runId;
        String id1 = "inv-1-" + tag + "-" + runId;
        String id2 = "inv-2-" + tag + "-" + runId;

        ArchiveStatus initial = client.archiveStatus();
        assertTrue(initial.configured());
        assertNull(initial.lastError());

        // Set policy archive="audit", verify decoded archive(), and verify omitted archive
        // never wipes it!
        Object installed =
                client.installPolicy(
                        type,
                        FlowPolicyOptions.builder().archive("audit").retentionTtlMs(100).build());
        assertEquals("audit", FlowPolicy.from(installed).archive());
        assertEquals("audit", client.policyGet(type, null).get("archive"));

        client.installPolicy(
                type,
                FlowPolicyOptions.builder()
                        .retry(new RetryPolicy(4, "fixed", 100L, 1_000L, 0, "failed"))
                        .build());
        assertEquals("audit", FlowPolicy.from(client.policyGet(type, null)).archive());

        for (String id : List.of(id1, id2)) {
            client.create(
                    CreateOptions.builder(id, type)
                            .partitionKey(part)
                            .payload(Map.of("invoice", id, "amount", 42))
                            .value("receipt", Map.of("currency", "EUR"))
                            .retentionTtlMs(100)
                            .build());
            List<ClaimedItem> claimed =
                    client.claimJobs(
                            ClaimDueOptions.builder(type, "billing-1").partitionKey(part).build());
            assertEquals(1, claimed.size());
            client.complete(
                    CompleteOptions.builder(
                                    id, claimed.get(0).leaseToken(), claimed.get(0).fencingToken())
                            .partitionKey(part)
                            .result(Map.of("paid", true))
                            .build());
        }

        awaitArchived(client, id1, part);
        awaitArchived(client, id2, part);
        assertNull(client.get(id1, part));
        assertNull(client.get(id2, part));

        verifyArchiveReadListRestoreErase(client, type, part, id1, id2);
    }

    private void verifyArchiveReadListRestoreErase(
            FerricStoreClient client, String type, String part, String id1, String id2) {
        ArchiveStatus withObjects = client.archiveStatus(ArchiveStatusOptions.withObjects());
        assertTrue(withObjects.configured());
        assertNull(withObjects.lastError());
        assertNotNull(withObjects.objects());
        assertTrue(
                withObjects.objects().size() >= 2,
                "expected .fpk and .fpi object keys, got " + withObjects.objects());
        ArchiveClassStatus audit =
                withObjects.classes().stream()
                        .filter(cls -> "audit".equals(cls.className()))
                        .findFirst()
                        .orElseThrow();
        assertTrue(audit.packs() >= 1L);
        assertTrue(audit.flows() >= 2L);

        ArchivedFlow got1 =
                client.archiveGet(
                        ArchiveGetOptions.builder(id1).partitionKey(part).history(10).build());
        assertNotNull(got1);
        assertEquals(id1, got1.flow().id());
        assertEquals("completed", got1.flow().state());
        assertEquals(Map.of("invoice", id1, "amount", 42), got1.flow().payload());
        assertEquals(Map.of("paid", true), got1.result());
        assertEquals(Map.of("currency", "EUR"), got1.flow().values().get("receipt"));
        assertEquals("audit", got1.archive().className());
        assertFalse(got1.archive().pack().isEmpty());
        assertTrue(got1.archive().unreadable().isEmpty());
        assertNotNull(got1.history());
        assertFalse(got1.history().isEmpty());

        assertNull(
                client.archiveGet(
                        ArchiveGetOptions.builder("does-not-exist-" + runId)
                                .partitionKey(part)
                                .build()));

        ArchiveListPage firstPage =
                client.archiveList(
                        ArchiveListOptions.builder(type).partitionKey(part).limit(1).build());
        assertEquals(1, firstPage.flows().size());
        assertNotNull(firstPage.cursor());

        List<String> iteratedIds = new ArrayList<>();
        for (ArchivedFlowSummary summary :
                client.iterateArchiveList(
                        ArchiveListOptions.builder(type)
                                .partitionKey(part)
                                .state("completed")
                                .limit(1)
                                .build())) {
            iteratedIds.add(summary.id());
        }
        assertEquals(2, iteratedIds.size());
        assertTrue(iteratedIds.contains(id1));
        assertTrue(iteratedIds.contains(id2));

        ArchivedFlow restored =
                client.archiveRestore(
                        ArchiveRestoreOptions.builder(id1)
                                .partitionKey(part)
                                .retentionTtlMs(60_000)
                                .build());
        assertEquals(id1, restored.flow().id());
        assertEquals("audit", restored.archive().className());
        FlowRecord liveAgain = client.get(id1, part);
        assertNotNull(liveAgain);
        assertEquals("completed", liveAgain.state());

        assertThrows(
                FlowAlreadyExistsException.class,
                () ->
                        client.archiveRestore(
                                ArchiveRestoreOptions.builder(id1).partitionKey(part).build()));
        assertThrows(
                FlowNotFoundException.class,
                () ->
                        client.archiveRestore(
                                ArchiveRestoreOptions.builder("missing-" + runId)
                                        .partitionKey(part)
                                        .build()));

        ArchiveEraseResult erased =
                client.archiveErase(ArchiveEraseOptions.builder(id1).partitionKey(part).build());
        assertEquals(1L, erased.flows());
        assertEquals(1L, erased.packs());
        assertEquals(ArchiveEraseResult.NODE_FINISHED, erased.node());
        assertNull(client.archiveGet(ArchiveGetOptions.builder(id1).partitionKey(part).build()));
        assertNotNull(client.archiveGet(ArchiveGetOptions.builder(id2).partitionKey(part).build()));

        ArchiveEraseResult erasedAgain =
                client.archiveErase(ArchiveEraseOptions.builder(id1).partitionKey(part).build());
        assertEquals(0L, erasedAgain.flows());
        assertEquals(0L, erasedAgain.packs());

        Object cleared =
                client.installPolicy(type, FlowPolicyOptions.builder().clearArchive().build());
        assertNull(FlowPolicy.from(cleared).archive());
        assertNull(client.policyGet(type, null).get("archive"));
    }

    private static void awaitArchived(FerricStoreClient client, String id, String partition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            if (client.get(id, partition) == null) {
                ArchivedFlow found =
                        client.archiveGet(
                                ArchiveGetOptions.builder(id).partitionKey(partition).build());
                if (found != null) {
                    return;
                }
            }
            Thread.sleep(200L);
        }
        throw new AssertionError("Flow " + id + " was not archived within 30s");
    }

    private static Process startArchiveNode(
            String binary,
            Path nodeDir,
            String host,
            int nativePort,
            int httpPort,
            String minioEndpoint,
            String archiveUrl,
            String clusterNodes,
            int peerPort,
            int nodeId)
            throws IOException {
        Files.createDirectories(nodeDir);
        List<String> args = new ArrayList<>();
        args.add(binary);
        args.add("--data-dir");
        args.add(nodeDir.resolve("data").toString());
        args.add("--host");
        args.add(host);
        args.add("--port");
        args.add(Integer.toString(nativePort));
        args.add("--shards");
        args.add("4");
        if (httpPort > 0) {
            args.add("--http-enabled");
            args.add("true");
            args.add("--http-bind");
            args.add(host);
            args.add("--http-port");
            args.add(Integer.toString(httpPort));
        }
        if (clusterNodes != null) {
            args.add("--peer-port");
            args.add(Integer.toString(peerPort));
            args.add("--discovery");
            args.add("static");
            args.add("--cluster-nodes");
            args.add(clusterNodes);
            args.add("--node-id");
            args.add(Integer.toString(nodeId));
        }
        ProcessBuilder pb = new ProcessBuilder(args);
        Map<String, String> env = pb.environment();
        env.put("AWS_ENDPOINT_URL", minioEndpoint);
        env.put("AWS_ALLOW_HTTP", "true");
        env.put("AWS_REGION", System.getenv().getOrDefault("AWS_REGION", "us-east-1"));
        env.put(
                "AWS_ACCESS_KEY_ID",
                System.getenv().getOrDefault("AWS_ACCESS_KEY_ID", "minioadmin"));
        env.put(
                "AWS_SECRET_ACCESS_KEY",
                System.getenv().getOrDefault("AWS_SECRET_ACCESS_KEY", "minioadmin"));
        env.put("FERRICSTORE_ARCHIVE_URL", archiveUrl);
        env.put("FERRICSTORE_ARCHIVE_CLASSES", "audit");
        env.put("FERRICSTORE_ARCHIVE_MAX_WAIT_MS", "1000");
        pb.redirectOutput(nodeDir.resolve("stdout.log").toFile());
        pb.redirectError(nodeDir.resolve("stderr.log").toFile());
        return pb.start();
    }

    private static void waitReady(Path stdoutLog, Process proc)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            if (!proc.isAlive()) {
                throw new IllegalStateException("ferricstore2 exited prematurely");
            }
            if (Files.exists(stdoutLog) && Files.readString(stdoutLog).contains("READY ")) {
                return;
            }
            Thread.sleep(100L);
        }
        throw new IllegalStateException("ferricstore2 did not become ready within 15s");
    }

    private static int findClusterLeaderWithFormatUpgrade(String host, int[] ports)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (System.nanoTime() < deadline) {
            for (int i = 0; i < ports.length; i++) {
                try (FerricStoreClient probe =
                        FerricStoreClient.connect("ferric://" + host + ":" + ports[i])) {
                    ArchiveStatus status = probe.archiveStatus();
                    if (status.configured()) {
                        try {
                            probe.command("CLUSTER.UPGRADE", "FINALIZE");
                        } catch (FerricStoreException ignored) {
                            // Already finalized or not required.
                        }
                        try {
                            probe.installPolicy(
                                    "upgrade-probe-" + i,
                                    FlowPolicyOptions.builder().archive("audit").build());
                            return i;
                        } catch (FerricStoreException ignored) {
                            // Format level 5 upgrade still finalizing.
                        }
                    }
                } catch (RuntimeException ignored) {
                    // Follower or still electing.
                }
            }
            Thread.sleep(250L);
        }
        return -1;
    }

    private static boolean isMinioReachable(String endpoint) {
        try {
            HttpURLConnection conn =
                    (HttpURLConnection)
                            URI.create(endpoint + "/minio/health/live").toURL().openConnection();
            conn.setConnectTimeout(1_000);
            conn.setReadTimeout(1_000);
            int code = conn.getResponseCode();
            conn.disconnect();
            return code == 200;
        } catch (IOException error) {
            return false;
        }
    }
}
