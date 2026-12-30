package com.ferricstore;

import static com.ferricstore.IntegrationTestEnvironment.assumeIntegration;
import static com.ferricstore.IntegrationTestEnvironment.connectJson;
import static com.ferricstore.IntegrationTestEnvironment.isHttpIntegration;
import static com.ferricstore.IntegrationTestEnvironment.suffix;
import static com.ferricstore.IntegrationTestEnvironment.transportUrl;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Live tests for temporary logins and zero-config worker self-renewal against ferricstore2 v0.2.17
 * over native TCP, authenticated TLS HTTP (JSON/MessagePack), push subscriptions, and a 3-node
 * cluster via a non-leader follower.
 */
@Timeout(120)
final class TemporaryLoginIntegrationTest {
    private final String runId = suffix();

    @BeforeEach
    void needsAServer() {
        assumeIntegration();
    }

    @Test
    void typedTemporaryLoginLifecycleScopingAndRedaction() {
        String scalerName = "scaler-" + runId;
        String scalerPassword = "scale-" + runId;
        String tenantPrefix = "tenant-" + runId + ":";
        String allowedType = "mail-" + runId;
        String forbiddenType = "pay-" + runId;

        try (FerricStoreClient admin = connectJson()) {
            admin.command(
                    "ACL",
                    "SETUSER",
                    scalerName,
                    "on",
                    ">" + scalerPassword,
                    "~" + tenantPrefix + "*",
                    "+@worker",
                    "+acl|issue");

            try (FerricStoreClient scaler = connectAs(scalerName, scalerPassword)) {
                TemporaryLogin login =
                        scaler.issueTemporaryLogin(
                                IssueTemporaryLoginOptions.builder(60)
                                        .maxSeconds(180)
                                        .name("mailer")
                                        .types(allowedType)
                                        .rules("~" + tenantPrefix + "*", "+@worker")
                                        .build());

                assertTrue(login.username().startsWith("mailer."), login.username());
                assertTrue(login.canSelfRenew());
                assertNotNull(login.maxExpiresAtMs());
                assertTrue(login.toString().contains("[REDACTED]"));
                assertFalse(login.toString().contains(login.password()));

                TemporaryLogin fixed =
                        scaler.issueTemporaryLogin(
                                IssueTemporaryLoginOptions.builder(60)
                                        .rules("~" + tenantPrefix + "*", "+@worker")
                                        .build());
                assertFalse(fixed.canSelfRenew());
                assertNull(fixed.maxExpiresAtMs());

                List<IssuedTemporaryLogin> ownIssued = scaler.listTemporaryLogins();
                assertTrue(
                        ownIssued.stream()
                                .anyMatch(
                                        item ->
                                                item.username().equals(login.username())
                                                        && item.issuer().equals(scalerName)));

                List<IssuedTemporaryLogin> byScaler =
                        admin.listTemporaryLogins(ListTemporaryLoginsOptions.byIssuer(scalerName));
                assertEquals(2, byScaler.size());

                List<IssuedTemporaryLogin> allIssued =
                        admin.listTemporaryLogins(ListTemporaryLoginsOptions.all());
                assertTrue(
                        allIssued.stream()
                                .anyMatch(item -> item.username().equals(login.username())));

                admin.create(
                        CreateOptions.builder("m-" + runId, allowedType)
                                .partitionKey(tenantPrefix + "1")
                                .payload("hello")
                                .build());
                admin.create(
                        CreateOptions.builder("p-" + runId, forbiddenType)
                                .partitionKey(tenantPrefix + "1")
                                .payload("secret")
                                .build());

                try (FerricStoreClient worker = connectAs(login.username(), login.password())) {
                    FlowRecord allowed = worker.get("m-" + runId, tenantPrefix + "1");
                    assertNotNull(allowed);
                    assertEquals("m-" + runId, allowed.id());

                    FerricStoreException deniedType =
                            assertThrows(
                                    FerricStoreException.class,
                                    () -> worker.get("p-" + runId, tenantPrefix + "1"));
                    assertTrue(deniedType.getMessage().contains("NOPERM"), deniedType.getMessage());

                    FerricStoreException deniedWhoami =
                            assertThrows(
                                    FerricStoreException.class,
                                    () -> worker.command("ACL", "WHOAMI"));
                    assertTrue(
                            deniedWhoami.getMessage().contains("NOPERM"),
                            deniedWhoami.getMessage());
                }

                TemporaryLoginRenewal renewed = scaler.renewTemporaryLogin(login.username(), 120);
                assertEquals(login.username(), renewed.username());
                assertTrue(renewed.expiresAtMs() >= login.expiresAtMs());

                assertEquals(
                        1L,
                        scaler.revokeTemporaryLogins(
                                RevokeTemporaryLoginsOptions.usernames(login.username())));
                assertEquals(1L, scaler.revokeTemporaryLogins(RevokeTemporaryLoginsOptions.all()));
                assertEquals(
                        0L,
                        admin.revokeTemporaryLogins(
                                RevokeTemporaryLoginsOptions.allBy(scalerName)));
            } finally {
                admin.command("ACL", "DELUSER", scalerName);
            }
        }
    }

    @Test
    void queueWorkerAutoSelfRenewsPastTtlAndDrainsGracefullyAtMaxLifetime() throws Exception {
        String scalerName = "scaler-q-" + runId;
        String scalerPassword = "scale-q-" + runId;
        String partition = "qpart-" + runId + ":1";
        String type = "qmail-" + runId;

        try (FerricStoreClient admin = connectJson()) {
            admin.command(
                    "ACL",
                    "SETUSER",
                    scalerName,
                    "on",
                    ">" + scalerPassword,
                    "~qpart-" + runId + ":*",
                    "+@worker",
                    "+acl|issue");

            try (FerricStoreClient scaler = connectAs(scalerName, scalerPassword)) {
                // TTL=2s, MAX=6s -> must self-renew past 2s, then drain cleanly when reaching 6s
                // max!
                TemporaryLogin login =
                        scaler.issueTemporaryLogin(
                                IssueTemporaryLoginOptions.builder(2)
                                        .maxSeconds(6)
                                        .name("qworker")
                                        .type(type)
                                        .rules("~qpart-" + runId + ":*", "+@worker")
                                        .build());

                admin.create(
                        CreateOptions.builder("job-1-" + runId, type)
                                .partitionKey(partition)
                                .payload("first")
                                .build());

                CountDownLatch expiringLatch = new CountDownLatch(1);
                List<LoginExpiringEvent> events = new CopyOnWriteArrayList<>();
                AtomicInteger handled = new AtomicInteger();

                try (FerricStoreClient workerClient =
                                connectAs(login.username(), login.password());
                        QueueWorkerSession session =
                                new QueueClient(workerClient)
                                        .queue(type)
                                        .worker("w1")
                                        .partitionKey(partition)
                                        .blockMs(500)
                                        .onLoginExpiring(
                                                event -> {
                                                    events.add(event);
                                                    expiringLatch.countDown();
                                                })
                                        .openSession(
                                                job -> {
                                                    handled.incrementAndGet();
                                                    return "ok";
                                                })) {
                    // First job runs immediately.
                    QueueWorkerResult first = session.runOnce();
                    assertEquals(1, first.completed());

                    // Wait past the initial 2s TTL (2.7s), keeping the session alive!
                    Thread.sleep(2_700L);
                    admin.create(
                            CreateOptions.builder("job-2-" + runId, type)
                                    .partitionKey(partition)
                                    .payload("after-ttl")
                                    .build());

                    // Worker must STILL be authenticated (self-renewed past 2s TTL) and complete
                    // job-2!
                    QueueWorkerResult second = session.runOnce();
                    assertEquals(1, second.completed());
                    assertEquals(2, handled.get());

                    // Wait for max_expires_at_ms to be reached and trigger graceful drain +
                    // callback.
                    assertTrue(
                            expiringLatch.await(10, TimeUnit.SECONDS),
                            "expected onLoginExpiring when reaching max lifetime");
                    assertTrue(session.isDraining());
                    assertEquals(1, events.size());
                    assertEquals(
                            LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED, events.get(0).reason());

                    // Enqueue another job after drain began; draining session MUST NOT claim it!
                    admin.create(
                            CreateOptions.builder("job-3-" + runId, type)
                                    .partitionKey(partition)
                                    .payload("after-drain")
                                    .build());
                    QueueWorkerResult afterDrain = session.runOnce();
                    assertEquals(0, afterDrain.claimed());
                    assertEquals("queued", admin.get("job-3-" + runId, partition).state());
                }
            } finally {
                admin.command("ACL", "DELUSER", scalerName);
            }
        }
    }

    @Test
    void workflowWorkerAndPushSubscriptionAutoSelfRenewPastTtl() throws Exception {
        assumeFalse(isHttpIntegration());
        String scalerName = "scaler-wp-" + runId;
        String scalerPassword = "scale-wp-" + runId;
        String partition = "wpart-" + runId + ":1";
        String wfType = "wf-" + runId;
        String pushType = "push-" + runId;

        try (FerricStoreClient admin = connectJson()) {
            admin.command(
                    "ACL",
                    "SETUSER",
                    scalerName,
                    "on",
                    ">" + scalerPassword,
                    "~wpart-" + runId + ":*",
                    "+@worker",
                    "+acl|issue");

            try (FerricStoreClient scaler = connectAs(scalerName, scalerPassword)) {
                TemporaryLogin login =
                        scaler.issueTemporaryLogin(
                                IssueTemporaryLoginOptions.builder(2)
                                        .maxSeconds(15)
                                        .name("pushwf")
                                        .types(wfType, pushType)
                                        .rules("~wpart-" + runId + ":*", "+@worker")
                                        .build());

                // Push subscription auto-self-renews past 2s TTL!
                try (FerricStoreClient pushClient = connectAs(login.username(), login.password());
                        FlowPushSubscription sub =
                                pushClient.openPushSubscription(
                                        PushSubscriptionOptions.builder(
                                                        ClaimDueOptions.builder(pushType, "pw")
                                                                .partitionKey(partition)
                                                                .leaseMs(30_000)
                                                                .build())
                                                .initialCredits(4)
                                                .build())) {
                    Thread.sleep(2_700L);
                    admin.create(
                            CreateOptions.builder("p1-" + runId, pushType)
                                    .partitionKey(partition)
                                    .payload("pushed")
                                    .build());
                    List<ClaimedItem> batch = sub.nextBatch(Duration.ofSeconds(5));
                    assertNotNull(batch);
                    assertEquals(1, batch.size());
                    ClaimedItem item = batch.get(0);
                    pushClient.complete(
                            CompleteOptions.builder(
                                            item.id(), item.leaseToken(), item.fencingToken())
                                    .partitionKey(item.partitionKey())
                                    .build());
                    assertEquals("completed", admin.get("p1-" + runId, partition).state());
                }

                // WorkflowWorker auto-self-renews past 2s TTL!
                TemporaryLogin wfLogin =
                        scaler.issueTemporaryLogin(
                                IssueTemporaryLoginOptions.builder(2)
                                        .maxSeconds(15)
                                        .name("wfworker")
                                        .type(wfType)
                                        .rules("~wpart-" + runId + ":*", "+@worker")
                                        .build());
                try (FerricStoreClient wfClient =
                        connectAs(wfLogin.username(), wfLogin.password())) {
                    Workflow wf = new WorkflowClient(wfClient).workflow(wfType, "start");
                    wf.state("start", ctx -> Outcomes.complete("finished"));
                    try (WorkflowWorkerSession session =
                            wf.worker("w", List.of("start"))
                                    .partitionKey(partition)
                                    .openSession()) {
                        Thread.sleep(2_700L);
                        admin.create(
                                CreateOptions.builder("wf1-" + runId, wfType)
                                        .state("start")
                                        .partitionKey(partition)
                                        .build());
                        assertEquals(1, session.runOnce());
                        assertEquals("completed", admin.get("wf1-" + runId, partition).state());
                    }
                }
            } finally {
                admin.command("ACL", "DELUSER", scalerName);
            }
        }
    }

    @Test
    void revocationWhileActiveFiresRevokedOrExpiredCallback() throws Exception {
        String scalerName = "scaler-rev-" + runId;
        String scalerPassword = "scale-rev-" + runId;
        String partition = "rpart-" + runId + ":1";
        String type = "rmail-" + runId;

        try (FerricStoreClient admin = connectJson()) {
            admin.command(
                    "ACL",
                    "SETUSER",
                    scalerName,
                    "on",
                    ">" + scalerPassword,
                    "~rpart-" + runId + ":*",
                    "+@worker",
                    "+acl|issue");

            try (FerricStoreClient scaler = connectAs(scalerName, scalerPassword)) {
                TemporaryLogin login =
                        scaler.issueTemporaryLogin(
                                IssueTemporaryLoginOptions.builder(2)
                                        .maxSeconds(30)
                                        .name("revworker")
                                        .type(type)
                                        .rules("~rpart-" + runId + ":*", "+@worker")
                                        .build());

                CountDownLatch revokedLatch = new CountDownLatch(1);
                List<LoginExpiringEvent> events = new CopyOnWriteArrayList<>();

                try (FerricStoreClient workerClient =
                                connectAs(login.username(), login.password());
                        QueueWorkerSession session =
                                new QueueClient(workerClient)
                                        .queue(type)
                                        .worker("w")
                                        .partitionKey(partition)
                                        .onLoginExpiring(
                                                event -> {
                                                    events.add(event);
                                                    revokedLatch.countDown();
                                                })
                                        .openSession(job -> "ok")) {
                    // Let initial probe establish ACTIVE state.
                    Thread.sleep(400L);
                    assertEquals(
                            1L,
                            scaler.revokeTemporaryLogins(
                                    RevokeTemporaryLoginsOptions.usernames(login.username())));

                    assertTrue(
                            revokedLatch.await(10, TimeUnit.SECONDS),
                            "expected revoked_or_expired callback after revocation");
                    assertTrue(session.isDraining());
                    assertEquals(1, events.size());
                    assertEquals(
                            LoginExpiringEvent.REASON_REVOKED_OR_EXPIRED, events.get(0).reason());
                }
            } finally {
                admin.command("ACL", "DELUSER", scalerName);
            }
        }
    }

    @Test
    void threeNodeClusterFollowerSupportsIssueSelfRenewAndRevoke(@TempDir Path clusterDir)
            throws Exception {
        assumeFalse(isHttpIntegration());
        String binary = System.getenv("FERRICSTORE_BINARY");
        assumeTrue(
                binary != null && Files.isExecutable(Path.of(binary)),
                "set FERRICSTORE_BINARY to run 3-node cluster temporary-login test");

        String loopback = InetAddress.getLoopbackAddress().getHostAddress();
        int[] nativePorts = freeThreePorts();
        int[] peerPorts = freeThreePorts();
        StringBuilder nodesArg = new StringBuilder();
        for (int i = 0; i < 3; i++) {
            if (i > 0) {
                nodesArg.append(',');
            }
            nodesArg.append(loopback)
                    .append(':')
                    .append(nativePorts[i])
                    .append(':')
                    .append(peerPorts[i]);
        }

        List<Process> processes = new ArrayList<>();
        try {
            for (int i = 0; i < 3; i++) {
                processes.add(
                        startClusterNode(
                                binary,
                                clusterDir.resolve("node-" + (i + 1)),
                                loopback,
                                nativePorts[i],
                                peerPorts[i],
                                nodesArg.toString(),
                                i + 1));
            }

            // Wait for leader election and set admin password on leader.
            int leaderIdx = -1;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
            while (leaderIdx < 0 && System.nanoTime() < deadline) {
                for (int i = 0; i < 3; i++) {
                    try (FerricStoreClient probe =
                            FerricStoreClient.connect(
                                    "ferric://" + loopback + ":" + nativePorts[i])) {
                        probe.command(
                                "ACL", "SETUSER", "default", "on", ">clusteradmin", "~*", "+@all");
                        leaderIdx = i;
                        break;
                    } catch (RuntimeException ignored) {
                        // Follower or not ready yet.
                    }
                }
                if (leaderIdx < 0) {
                    Thread.sleep(200L);
                }
            }
            assertTrue(leaderIdx >= 0, "cluster failed to elect a leader within 40s");
            int followerIdx = (leaderIdx + 1) % 3;

            try (FerricStoreClient admin =
                    FerricStoreClient.connect(
                            "ferric://default:clusteradmin@"
                                    + loopback
                                    + ":"
                                    + nativePorts[leaderIdx],
                            new JsonCodec())) {
                // Wait for the newly formed group to raise its active format level to 4
                // (a fresh 3-node cluster can briefly report level 1 right after election
                // until every member reports its level and the group finalizes).
                long upgradeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                while (true) {
                    try {
                        admin.command(
                                "ACL",
                                "SETUSER",
                                "scaler",
                                "on",
                                ">scale",
                                "~acme:*",
                                "+@worker",
                                "+acl|issue");
                        break;
                    } catch (FerricStoreException err) {
                        if (System.nanoTime() >= upgradeDeadline
                                || err.getMessage() == null
                                || !err.getMessage().contains("format level")) {
                            throw err;
                        }
                        try {
                            admin.command("CLUSTER.UPGRADE", "FINALIZE");
                        } catch (FerricStoreException ignored) {
                            // Members may still be reporting their format levels.
                        }
                        Thread.sleep(200L);
                    }
                }
                admin.create(
                        CreateOptions.builder("cf1", "mail")
                                .partitionKey("acme:1")
                                .payload("cluster-job")
                                .build());
            }
            // Wait briefly for ACL replication to follower.
            Thread.sleep(1_000L);

            // Connect BOTH scaler and temporary worker directly to the FOLLOWER node!
            try (FerricStoreClient followerScaler =
                    FerricStoreClient.connect(
                            "ferric://scaler:scale@" + loopback + ":" + nativePorts[followerIdx],
                            new JsonCodec())) {
                TemporaryLogin login =
                        followerScaler.issueTemporaryLogin(
                                IssueTemporaryLoginOptions.builder(2)
                                        .maxSeconds(20)
                                        .name("cworker")
                                        .type("mail")
                                        .rules("~acme:*", "+@worker")
                                        .build());
                assertTrue(login.username().startsWith("cworker."));

                try (FerricStoreClient followerWorker =
                                FerricStoreClient.connect(
                                        "ferric://"
                                                + login.username()
                                                + ":"
                                                + login.password()
                                                + "@"
                                                + loopback
                                                + ":"
                                                + nativePorts[followerIdx],
                                        new JsonCodec());
                        QueueWorkerSession session =
                                new QueueClient(followerWorker)
                                        .queue("mail")
                                        .worker("cw")
                                        .partitionKey("acme:1")
                                        .openSession(job -> "cluster-done")) {
                    // Wait past the 2s TTL so LoginRenewal MUST self-renew through the follower!
                    Thread.sleep(3_000L);
                    assertFalse(session.isDraining());
                    // Read via the follower past initial TTL confirms login is still valid.
                    FlowRecord readFromFollower = followerWorker.get("cf1", "acme:1");
                    assertNotNull(readFromFollower);
                    assertEquals("cf1", readFromFollower.id());
                }

                // Also verify the self-renewed login can claim and complete the Flow on the leader.
                try (FerricStoreClient leaderWorker =
                        FerricStoreClient.connect(
                                "ferric://"
                                        + login.username()
                                        + ":"
                                        + login.password()
                                        + "@"
                                        + loopback
                                        + ":"
                                        + nativePorts[leaderIdx],
                                new JsonCodec())) {
                    QueueWorkerResult result =
                            new QueueClient(leaderWorker)
                                    .queue("mail")
                                    .worker("cw")
                                    .partitionKey("acme:1")
                                    .runOnce(job -> "cluster-done");
                    assertEquals(1, result.completed());
                }

                assertEquals(
                        1L,
                        followerScaler.revokeTemporaryLogins(
                                RevokeTemporaryLoginsOptions.usernames(login.username())));
            }
        } finally {
            for (Process proc : processes) {
                proc.destroyForcibly();
                proc.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    private static FerricStoreClient connectAs(String username, String password) {
        String baseUrl = transportUrl();
        if (!isHttpIntegration()) {
            URI uri = URI.create(baseUrl);
            String hostPort = uri.getHost() + (uri.getPort() > 0 ? ":" + uri.getPort() : "");
            String authUrl = uri.getScheme() + "://" + username + ":" + password + "@" + hostPort;
            NativeTransportOptions.Builder options = NativeTransportOptions.builder();
            String caFile = System.getenv("FERRICSTORE_CA_FILE");
            if (caFile != null && !caFile.isBlank()) {
                options.sslContext(trustContext(Path.of(caFile)));
            }
            return FerricStoreClient.connect(authUrl, new JsonCodec(), options.build());
        }
        HttpTransportOptions.Builder options =
                HttpTransportOptions.builder()
                        .username(username)
                        .password(password)
                        .maxConcurrentRequests(16)
                        .compact(
                                "msgpack"
                                        .equals(
                                                System.getenv()
                                                        .getOrDefault(
                                                                "FERRICSTORE_HTTP_FORMAT", "json")))
                        .preferredVersion(HttpClient.Version.HTTP_1_1);
        if (baseUrl.startsWith("http://")) {
            options.allowInsecureBasicAuthentication(true);
        }
        String caFile = System.getenv("FERRICSTORE_CA_FILE");
        if (caFile != null && !caFile.isBlank()) {
            options.sslContext(trustContext(Path.of(caFile)));
        }
        return FerricStoreClient.connect(baseUrl, new JsonCodec(), options.build());
    }

    private static Process startClusterNode(
            String binary,
            Path nodeDir,
            String host,
            int nativePort,
            int peerPort,
            String clusterNodes,
            int nodeId)
            throws IOException {
        Files.createDirectories(nodeDir);
        return new ProcessBuilder(
                        binary,
                        "--data-dir",
                        nodeDir.toString(),
                        "--host",
                        host,
                        "--port",
                        Integer.toString(nativePort),
                        "--peer-port",
                        Integer.toString(peerPort),
                        "--shards",
                        "4",
                        "--discovery",
                        "static",
                        "--cluster-nodes",
                        clusterNodes,
                        "--node-id",
                        Integer.toString(nodeId))
                .redirectErrorStream(true)
                .start();
    }

    private static int[] freeThreePorts() throws IOException {
        InetAddress loopback = InetAddress.getLoopbackAddress();
        try (ServerSocket first = new ServerSocket(0, 50, loopback);
                ServerSocket second = new ServerSocket(0, 50, loopback);
                ServerSocket third = new ServerSocket(0, 50, loopback)) {
            return new int[] {first.getLocalPort(), second.getLocalPort(), third.getLocalPort()};
        }
    }

    private static SSLContext trustContext(Path certificateFile) {
        try (InputStream input = Files.newInputStream(certificateFile)) {
            Certificate certificate =
                    CertificateFactory.getInstance("X.509").generateCertificate(input);
            KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
            trustStore.load(null, null);
            trustStore.setCertificateEntry("ferricstore-http", certificate);
            TrustManagerFactory trustManagers =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trustManagers.init(trustStore);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, trustManagers.getTrustManagers(), null);
            return context;
        } catch (IOException | GeneralSecurityException error) {
            throw new IllegalStateException("failed to load FerricStore integration CA", error);
        }
    }
}
