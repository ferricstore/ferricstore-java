package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
final class LoginRenewalTest {
    @Test
    void nullEmptyAndDefaultUsernamesSendZeroCommands() {
        AtomicInteger commands = new AtomicInteger();
        CommandExecutor exec =
                args -> {
                    commands.incrementAndGet();
                    return Map.of();
                };
        for (String user : new String[] {null, "", "default"}) {
            assertNoOpForUsername(exec, commands, user);
        }
    }

    private static void assertNoOpForUsername(
            CommandExecutor exec, AtomicInteger commands, String user) {
        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(exec, new RawCodec(), user);
        FakeScheduler scheduler = new FakeScheduler();
        try (LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        null,
                        LoginRenewalTest::ignoreDrain,
                        scheduler,
                        () -> 0L,
                        () -> 1_000_000L,
                        () -> 0.5d)) {
            assertFalse(renewal.isActive());
            assertEquals(0, scheduler.scheduledCount());
            assertEquals(0, commands.get());
        }
    }

    @Test
    void initialProbeDisablesSilentlyWhenNoMaxOrPermanentlyRefused() {
        List<Function<List<Object>, Object>> responses =
                List.of(
                        args -> {
                            Map<String, Object> reply = new LinkedHashMap<>();
                            reply.put("username", "worker.1");
                            reply.put("expires_at_ms", 2_000_000L);
                            reply.put("max_expires_at_ms", null);
                            return reply;
                        },
                        args -> {
                            throw new NativeServerException(
                                    NativeProtocol.STATUS_NOPERM, "NOPERM cannot run acl.renew");
                        },
                        args -> {
                            throw new NativeServerException(
                                    NativeProtocol.STATUS_ERROR,
                                    "ERR no temporary login 'worker.1'");
                        },
                        args -> {
                            throw new NativeServerException(
                                    NativeProtocol.STATUS_ERROR, "ERR unknown subcommand 'renew'");
                        },
                        args -> {
                            throw new NativeServerException(
                                    NativeProtocol.STATUS_ERROR,
                                    "ERR ACL RENEW needs format level 4; send CLUSTER.UPGRADE FINALIZE");
                        });

        for (Function<List<Object>, Object> responder : responses) {
            assertProbeDisablesSilently(responder);
        }
    }

    private static void assertProbeDisablesSilently(Function<List<Object>, Object> responder) {
        AtomicInteger calls = new AtomicInteger();
        List<LoginExpiringEvent> events = new CopyOnWriteArrayList<>();
        AtomicInteger drains = new AtomicInteger();
        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            calls.incrementAndGet();
                            assertEquals(
                                    List.of("ACL", "RENEW", "worker.1", "TTL", "604800"), args);
                            return responder.apply(args);
                        },
                        new RawCodec(),
                        "worker.1");
        FakeScheduler scheduler = new FakeScheduler();
        try (LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        events::add,
                        reason -> drains.incrementAndGet(),
                        scheduler,
                        () -> 0L,
                        () -> 1_000_000L,
                        () -> 0.5d)) {
            scheduler.runNext();
            assertEquals(1, calls.get());
            assertEquals(0, scheduler.pendingCount());
            assertEquals(0, events.size());
            assertEquals(0, drains.get());
            assertFalse(renewal.isActive());
        }
    }

    @Test
    void initialProbeRetriesTransientFailuresWithExponentialBackoffUpToThirtySeconds() {
        AtomicInteger attempts = new AtomicInteger();
        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            int n = attempts.incrementAndGet();
                            if (n == 1) {
                                throw new OverloadedException("BUSY try later", null);
                            }
                            if (n == 2) {
                                throw new NativeServerException(
                                        NativeProtocol.STATUS_REROUTE, "REROUTE leader");
                            }
                            if (n == 3) {
                                throw new NativeServerException(
                                        NativeProtocol.STATUS_ERROR, "ERR flow store unavailable");
                            }
                            if (n <= 7) {
                                throw new NativeProtocolException("connection lost");
                            }
                            return Map.of(
                                    "username",
                                    "worker.1",
                                    "expires_at_ms",
                                    1_010_000L,
                                    "max_expires_at_ms",
                                    1_100_000L,
                                    "remaining_ms",
                                    10_000L);
                        },
                        new RawCodec(),
                        "worker.1");

        FakeScheduler scheduler = new FakeScheduler();
        try (LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        null,
                        LoginRenewalTest::ignoreDrain,
                        scheduler,
                        () -> 0L,
                        () -> 1_000_000L,
                        () -> 0.5d)) {
            List<Long> backoffDelays = new ArrayList<>();
            for (int i = 0; i < 7; i++) {
                scheduler.runNext();
                backoffDelays.add(scheduler.lastDelayMs());
            }
            assertEquals(
                    List.of(1_000L, 2_000L, 4_000L, 8_000L, 16_000L, 30_000L, 30_000L),
                    backoffDelays);
            scheduler.runNext();
            assertTrue(renewal.isActive());
            assertEquals(5_000L, scheduler.lastDelayMs());
        }
    }

    @Test
    void tier1ServerClockFieldsOverrideSkewedLocalWallClock() {
        AtomicLong monoNanos = new AtomicLong(10_000_000_000L);
        // Wall clock is 5 days behind server clock!
        AtomicLong wallMs = new AtomicLong(1_700_000_000_000L - Duration.ofDays(5).toMillis());
        AtomicInteger calls = new AtomicInteger();

        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            int n = calls.incrementAndGet();
                            if (n == 1) {
                                return Map.of(
                                        "username",
                                        "worker.1",
                                        "expires_at_ms",
                                        1_700_000_010_000L,
                                        "max_expires_at_ms",
                                        1_700_000_100_000L,
                                        "server_now_ms",
                                        1_700_000_000_000L);
                            }
                            return Map.of(
                                    "username",
                                    "worker.1",
                                    "expires_at_ms",
                                    1_700_000_015_000L,
                                    "max_expires_at_ms",
                                    1_700_000_100_000L);
                        },
                        new RawCodec(),
                        "worker.1");

        FakeScheduler scheduler = new FakeScheduler();
        try (LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        null,
                        LoginRenewalTest::ignoreDrain,
                        scheduler,
                        monoNanos::get,
                        wallMs::get,
                        () -> 0.5d)) {
            scheduler.runNext();
            assertTrue(renewal.isActive());
            // Tier 1: remaining = 10_000ms -> 0.50 factor = 5_000ms.
            assertEquals(5_000L, scheduler.lastDelayMs());

            // Jump wall clock wildly (+12 hours!), advance monotonic clock by 5s.
            wallMs.addAndGet(Duration.ofHours(12).toMillis());
            monoNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(5_000L));
            scheduler.runNext();
            // Tier 3 (anchored monotonic clock): serverNow = 1_700_000_005_000 -> remaining =
            // 10_000ms -> 5_000ms.
            assertEquals(5_000L, scheduler.lastDelayMs());
        }
    }

    @Test
    void tier2bFlowClaimCalibratesServerClockAndReschedulesSoonerWhenWallClockWasBehind() {
        AtomicLong monoNanos = new AtomicLong(5_000_000_000L);
        // Wall clock is 10 minutes behind server clock -> Tier 4 sees wallRem = 604_000ms (still <=
        // 604_800_000).
        long realServerNow = 1_700_000_000_000L;
        long skewedWallNow = realServerNow - 600_000L;

        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args ->
                                Map.of(
                                        "username",
                                        "worker.1",
                                        "expires_at_ms",
                                        realServerNow + 4_000L,
                                        "max_expires_at_ms",
                                        realServerNow + 60_000L),
                        new RawCodec(),
                        "worker.1");

        FakeScheduler scheduler = new FakeScheduler();
        try (LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        null,
                        LoginRenewalTest::ignoreDrain,
                        scheduler,
                        monoNanos::get,
                        () -> skewedWallNow,
                        () -> 0.5d)) {
            scheduler.runNext();
            // Before claim: wallRem = 604_000ms, headroom = 56_000ms -> clamped to 56_000ms (too
            // late for 4s TTL!).
            assertEquals(56_000L, scheduler.lastDelayMs());

            // 100ms later, worker claims a Flow with leaseMs = 30_000 and lease_deadline_ms =
            // realServerNow + 100 + 30_000!
            monoNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(100L));
            renewal.calibrateFromLease(realServerNow + 100L + 30_000L, 30_000L);

            // Immediately rescheduled sooner! remaining = 3_900ms -> 0.50 factor = 1_950ms!
            assertEquals(1_950L, scheduler.lastDelayMs());
            assertEquals(1, scheduler.pendingCount());
        }
    }

    @Test
    void tier4FallbackProtectsAgainstOutOfRangeWallClockSkew() {
        long serverNow = 1_700_000_000_000L;
        // Case A: local wall clock is 1 hour AHEAD of server -> wallRem <= 0!
        FerricStoreClient aheadClient =
                FerricStoreClient.fromExecutorForTesting(
                        args ->
                                Map.of(
                                        "username",
                                        "worker.1",
                                        "expires_at_ms",
                                        serverNow + 6_000L,
                                        "max_expires_at_ms",
                                        serverNow + 60_000L),
                        new RawCodec(),
                        "worker.1");
        FakeScheduler schedulerA = new FakeScheduler();
        try (LoginRenewal renewalA =
                LoginRenewal.startForTesting(
                        aheadClient,
                        null,
                        LoginRenewalTest::ignoreDrain,
                        schedulerA,
                        () -> 0L,
                        () -> serverNow + 3_600_000L,
                        () -> 0.5d)) {
            schedulerA.runNext();
            assertTrue(renewalA.isActive());
            // Fallback safe remaining = min(10_000, max(1_000, 54_000)) = 10_000 -> 50% = 5_000ms.
            assertEquals(5_000L, schedulerA.lastDelayMs());
        }

        // Case B: local wall clock is 10 days BEHIND server -> wallRem > 604_800_000!
        FerricStoreClient behindClient =
                FerricStoreClient.fromExecutorForTesting(
                        args ->
                                Map.of(
                                        "username",
                                        "worker.1",
                                        "expires_at_ms",
                                        serverNow + 4_000L,
                                        "max_expires_at_ms",
                                        serverNow + 8_000L),
                        new RawCodec(),
                        "worker.1");
        FakeScheduler schedulerB = new FakeScheduler();
        try (LoginRenewal renewalB =
                LoginRenewal.startForTesting(
                        behindClient,
                        null,
                        LoginRenewalTest::ignoreDrain,
                        schedulerB,
                        () -> 0L,
                        () -> serverNow - Duration.ofDays(10).toMillis(),
                        () -> 0.5d)) {
            schedulerB.runNext();
            assertTrue(renewalB.isActive());
            // Fallback safe remaining = min(10_000, max(1_000, 4_000)) = 4_000 -> 50% = 2_000ms.
            assertEquals(2_000L, schedulerB.lastDelayMs());
        }
    }

    @Test
    void delayJitterBoundsAndHeadroomClamping() {
        // rng=0.0 -> 0.40, rng=0.999999 -> ~0.60
        assertEquals(4_000L, LoginRenewal.computeDelayMs(10_000L, 50_000L, 0.0d));
        assertEquals(5_000L, LoginRenewal.computeDelayMs(10_000L, 50_000L, 0.5d));
        assertEquals(6_000L, LoginRenewal.computeDelayMs(10_000L, 50_000L, 1.0d));

        // Headroom clamp when headroom < delay
        assertEquals(1_500L, LoginRenewal.computeDelayMs(10_000L, 1_500L, 0.5d));
        // Minimum floor 100ms
        assertEquals(100L, LoginRenewal.computeDelayMs(10_000L, 20L, 0.5d));
        assertEquals(100L, LoginRenewal.computeDelayMs(0L, 5_000L, 0.5d));
    }

    @Test
    void tier2aHttpDateHeaderCalibratesServerClockWithConservativeOneSecondMargin()
            throws Exception {
        long serverEpochSec = 1_800_000_000L; // Far future epoch so local wall clock is skewed!
        long serverEpochMs = serverEpochSec * 1_000L;
        String httpDate =
                DateTimeFormatter.RFC_1123_DATE_TIME.format(
                        Instant.ofEpochSecond(serverEpochSec).atOffset(ZoneOffset.UTC));

        try (ServerSocket server = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
            String body =
                    "{\"encoding\":\""
                            + HttpBinaryEnvelope.ENCODING
                            + "\",\"results\":[{\"status\":\"ok\",\"value\":{"
                            + "\"username\":\"worker.http\","
                            + "\"expires_at_ms\":"
                            + (serverEpochMs + 10_000L)
                            + ",\"max_expires_at_ms\":"
                            + (serverEpochMs + 60_000L)
                            + "}}]}";
            byte[] bodyBytes = body.getBytes(StandardCharsets.UTF_8);
            String responseHead =
                    "HTTP/1.1 200 OK\r\n"
                            + "Content-Type: application/json\r\n"
                            + "Date: "
                            + httpDate
                            + "\r\n"
                            + "Content-Length: "
                            + bodyBytes.length
                            + "\r\n"
                            + "Connection: close\r\n\r\n";
            byte[] headBytes = responseHead.getBytes(StandardCharsets.US_ASCII);

            Thread responder =
                    new Thread(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    InputStream in = socket.getInputStream();
                                    byte[] buf = new byte[4096];
                                    int read = in.read(buf);
                                    if (read > 0) {
                                        OutputStream out = socket.getOutputStream();
                                        out.write(headBytes);
                                        out.write(bodyBytes);
                                        out.flush();
                                    }
                                } catch (IOException ignored) {
                                    // Test server closed after answering.
                                }
                            },
                            "http-date-test-server");
            responder.setDaemon(true);
            responder.start();

            HttpTransportOptions options =
                    HttpTransportOptions.builder()
                            .username("worker.http")
                            .password("secret")
                            .allowInsecureBasicAuthentication(true)
                            .build();
            try (FerricStoreClient client =
                    FerricStoreClient.connect(
                            "http://127.0.0.1:" + server.getLocalPort(),
                            new JsonCodec(),
                            options)) {
                FakeScheduler scheduler = new FakeScheduler();
                try (LoginRenewal renewal =
                        LoginRenewal.startForTesting(
                                client,
                                null,
                                LoginRenewalTest::ignoreDrain,
                                scheduler,
                                System::nanoTime,
                                () -> 1_000_000L, // wildly wrong wall clock!
                                () -> 0.5d)) {
                    // First scheduled task submits the async HTTP ACL RENEW request.
                    scheduler.runNext();
                    // Completion handler is dispatched back onto the renewal scheduler.
                    scheduler.awaitAndRunNext();
                    assertTrue(renewal.isActive());
                    // expires_at_ms - dateMs = 10_000ms, minus 1_000ms conservative margin =
                    // 9_000ms
                    // 50% of 9_000ms = ~4_500ms (allow slight elapsed ms between HTTP response and
                    // calculation).
                    long delay = scheduler.lastDelayMs();
                    assertTrue(
                            delay >= 4_000L && delay <= 4_600L,
                            "expected ~4500ms from HTTP Date - 1000ms margin, got " + delay);
                }
            }
            responder.join(2_000L);
        }
    }

    @Test
    void permanentAuthRefusalAfterActiveTriggersDrainAndRevokedOrExpiredEventOnce() {
        AtomicInteger calls = new AtomicInteger();
        List<LoginExpiringEvent> events = new CopyOnWriteArrayList<>();
        List<String> drainReasons = new CopyOnWriteArrayList<>();

        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            int n = calls.incrementAndGet();
                            if (n == 1) {
                                return Map.of(
                                        "username",
                                        "worker.1",
                                        "expires_at_ms",
                                        1_010_000L,
                                        "max_expires_at_ms",
                                        1_050_000L,
                                        "remaining_ms",
                                        10_000L);
                            }
                            // Simulates NativeExecutor reconnect wrapping WRONGPASS inside
                            // NativeProtocolException!
                            throw NativeProtocolException.notSent(
                                    "failed to reconnect native connection",
                                    new NativeServerException(
                                            NativeProtocol.STATUS_AUTH,
                                            "WRONGPASS invalid username-password pair"));
                        },
                        new RawCodec(),
                        "worker.1");

        FakeScheduler scheduler = new FakeScheduler();
        try (LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        event -> {
                            events.add(event);
                            throw new IllegalStateException("callback boom must be caught");
                        },
                        drainReasons::add,
                        scheduler,
                        () -> 0L,
                        () -> 1_000_000L,
                        () -> 0.5d)) {
            scheduler.runNext();
            assertTrue(renewal.isActive());
            scheduler.runNext();

            assertFalse(renewal.isActive());
            assertEquals(0, scheduler.pendingCount());
            assertEquals(List.of(LoginExpiringEvent.REASON_REVOKED_OR_EXPIRED), drainReasons);
            assertEquals(1, events.size());
            assertEquals(
                    new LoginExpiringEvent(
                            "worker.1",
                            1_010_000L,
                            1_050_000L,
                            LoginExpiringEvent.REASON_REVOKED_OR_EXPIRED),
                    events.get(0));
        }
    }

    @Test
    void reachingMaxLifetimeInQueueWorkerDrainsGracefullyAndLetsHeldJobFinish() throws Exception {
        ExecutorService pool = Executors.newCachedThreadPool();
        CountDownLatch handlerEntered = new CountDownLatch(1);
        CountDownLatch allowFinish = new CountDownLatch(1);
        CountDownLatch expiringFired = new CountDownLatch(1);
        AtomicInteger renewCalls = new AtomicInteger();
        AtomicInteger claimCalls = new AtomicInteger();
        List<String> completed = new CopyOnWriteArrayList<>();
        List<LoginExpiringEvent> events = new CopyOnWriteArrayList<>();

        long base = System.currentTimeMillis();
        CommandExecutor exec =
                args -> {
                    String cmd = Resp.string(args.get(0));
                    if ("ACL".equals(cmd)) {
                        int n = renewCalls.incrementAndGet();
                        if (n == 1) {
                            // Remaining 300ms -> schedules next renew in ~120..180ms.
                            return Map.of(
                                    "username",
                                    "worker.drain",
                                    "expires_at_ms",
                                    base + 300L,
                                    "max_expires_at_ms",
                                    base + 600L,
                                    "remaining_ms",
                                    300L);
                        }
                        // Second renew hits max_expires_at_ms!
                        return Map.of(
                                "username",
                                "worker.drain",
                                "expires_at_ms",
                                base + 600L,
                                "max_expires_at_ms",
                                base + 600L,
                                "remaining_ms",
                                300L);
                    }
                    if ("FLOW.CLAIM_DUE".equals(cmd)) {
                        int n = claimCalls.incrementAndGet();
                        return List.of(
                                Resp.testMap(
                                        "id",
                                        "job-" + n,
                                        "type",
                                        "mail",
                                        "state",
                                        "running",
                                        "run_state",
                                        "queued",
                                        "partition_key",
                                        "acme:1",
                                        "lease_token",
                                        "w:" + base + ":" + n,
                                        "lease_deadline_ms",
                                        base + 30_000L,
                                        "fencing_token",
                                        1L,
                                        "version",
                                        1L));
                    }
                    if ("FLOW.COMPLETE".equals(cmd)) {
                        completed.add(Resp.string(args.get(1)));
                        return "OK";
                    }
                    return "OK";
                };

        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(exec, new JsonCodec(), "worker.drain");
        try (QueueWorkerSession session =
                new QueueClient(client)
                        .queue("mail")
                        .worker("w")
                        .batchSize(10)
                        .concurrency(1)
                        .onLoginExpiring(
                                event -> {
                                    events.add(event);
                                    expiringFired.countDown();
                                    throw new IllegalStateException("user callback error");
                                })
                        .openSession(
                                job -> {
                                    handlerEntered.countDown();
                                    assertTrue(allowFinish.await(10, TimeUnit.SECONDS));
                                    return "done";
                                })) {
            Future<QueueWorkerResult> round = pool.submit(session::runOnce);
            assertTrue(handlerEntered.await(5, TimeUnit.SECONDS));
            assertTrue(expiringFired.await(5, TimeUnit.SECONDS));
            assertTrue(session.isDraining());

            allowFinish.countDown();
            QueueWorkerResult result = round.get(5, TimeUnit.SECONDS);

            // Held job completed cleanly, and NO second batch was claimed!
            assertEquals(new QueueWorkerResult(1, 1, 0, 0, 0), result);
            assertEquals(List.of("job-1"), completed);
            assertEquals(1, claimCalls.get());
            assertEquals(1, events.size());
            assertEquals(LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED, events.get(0).reason());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void closeStopsRenewalDaemonPromptlyWithinBudget() {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch blocked = new CountDownLatch(1);
        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            started.countDown();
                            try {
                                if (!blocked.await(10, TimeUnit.SECONDS)) {
                                    return Map.of();
                                }
                            } catch (InterruptedException ignored) {
                                Thread.currentThread().interrupt();
                            }
                            return Map.of();
                        },
                        new RawCodec(),
                        "worker.slow");

        LoginRenewal renewal = LoginRenewal.start(client, null, LoginRenewalTest::ignoreDrain);
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }

        long startNanos = System.nanoTime();
        renewal.close();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        blocked.countDown();

        assertTrue(elapsedMs < 1_000L, "close() must not block shutdown; took " + elapsedMs + "ms");
    }

    @Test
    void callingSessionDrainInsideOnLoginExpiringDoesNotDeadlock() throws Exception {
        CountDownLatch callbackDone = new CountDownLatch(1);
        AtomicReference<QueueWorkerSession> sessionRef = new AtomicReference<>();
        AtomicReference<WorkerDrainResult> drainResult = new AtomicReference<>();

        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            if ("ACL".equals(Resp.string(args.get(0)))) {
                                return Map.of(
                                        "username",
                                        "worker.selfdrain",
                                        "expires_at_ms",
                                        5_000L,
                                        "max_expires_at_ms",
                                        5_000L,
                                        "remaining_ms",
                                        1_000L);
                            }
                            return List.of();
                        },
                        new JsonCodec(),
                        "worker.selfdrain");

        try (QueueWorkerSession session =
                new QueueClient(client)
                        .queue("mail")
                        .worker("w")
                        .onLoginExpiring(
                                event -> {
                                    QueueWorkerSession current = sessionRef.get();
                                    if (current != null) {
                                        drainResult.set(current.drain(Duration.ofSeconds(2)));
                                    }
                                    callbackDone.countDown();
                                })
                        .openSession(job -> "ok")) {
            sessionRef.set(session);
            assertTrue(callbackDone.await(5, TimeUnit.SECONDS));
            assertNotNull(session);
        }
    }

    @Test
    void transientFailureAfterActiveUsesExponentialBackoffAndResetsOnSuccess() {
        AtomicInteger calls = new AtomicInteger();
        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            int n = calls.incrementAndGet();
                            if (n == 1) {
                                return Map.of(
                                        "username",
                                        "worker.1",
                                        "expires_at_ms",
                                        1_010_000L,
                                        "max_expires_at_ms",
                                        1_200_000L,
                                        "remaining_ms",
                                        10_000L);
                            }
                            if (n <= 8) {
                                throw new NativeProtocolException("temporary drop");
                            }
                            if (n == 9) {
                                return Map.of(
                                        "username",
                                        "worker.1",
                                        "expires_at_ms",
                                        1_020_000L,
                                        "max_expires_at_ms",
                                        1_200_000L,
                                        "remaining_ms",
                                        10_000L);
                            }
                            throw new OverloadedException("BUSY again", null);
                        },
                        new RawCodec(),
                        "worker.1");

        FakeScheduler scheduler = new FakeScheduler();
        try (LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        null,
                        LoginRenewalTest::ignoreDrain,
                        scheduler,
                        () -> 0L,
                        () -> 1_000_000L,
                        () -> 0.5d)) {
            scheduler.runNext();
            assertTrue(renewal.isActive());

            List<Long> delays = new ArrayList<>();
            for (int i = 0; i < 7; i++) {
                scheduler.runNext();
                delays.add(scheduler.lastDelayMs());
            }
            assertEquals(
                    List.of(1_000L, 2_000L, 4_000L, 8_000L, 16_000L, 30_000L, 30_000L), delays);

            // Recovery resets backoff back to 1s on next transient error.
            scheduler.runNext();
            assertEquals(5_000L, scheduler.lastDelayMs());
            scheduler.runNext();
            assertEquals(1_000L, scheduler.lastDelayMs());
        }
    }

    @Test
    void permanentHttp401AfterActiveTriggersRevokedOrExpired() {
        AtomicInteger calls = new AtomicInteger();
        List<LoginExpiringEvent> events = new CopyOnWriteArrayList<>();
        List<String> drainReasons = new CopyOnWriteArrayList<>();

        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            int n = calls.incrementAndGet();
                            if (n == 1) {
                                return Map.of(
                                        "username",
                                        "worker.http",
                                        "expires_at_ms",
                                        2_000_000L,
                                        "max_expires_at_ms",
                                        2_100_000L,
                                        "remaining_ms",
                                        10_000L);
                            }
                            throw new HttpTransportException(
                                    "unauthenticated",
                                    401,
                                    "unauthenticated",
                                    false,
                                    false,
                                    null,
                                    Map.of(),
                                    null);
                        },
                        new RawCodec(),
                        "worker.http");

        FakeScheduler scheduler = new FakeScheduler();
        try (LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        events::add,
                        drainReasons::add,
                        scheduler,
                        () -> 0L,
                        () -> 1_990_000L,
                        () -> 0.5d)) {
            scheduler.runNext();
            assertTrue(renewal.isActive());
            scheduler.runNext();
            assertFalse(renewal.isActive());
            assertEquals(List.of(LoginExpiringEvent.REASON_REVOKED_OR_EXPIRED), drainReasons);
            assertEquals(1, events.size());
            assertEquals(LoginExpiringEvent.REASON_REVOKED_OR_EXPIRED, events.get(0).reason());
        }
    }

    @Test
    void initialProbeAtMaxLifetimeDrainsImmediatelyWithoutThrowingOnRunOnce() throws Exception {
        CountDownLatch fired = new CountDownLatch(1);
        AtomicInteger claimCalls = new AtomicInteger();
        List<LoginExpiringEvent> events = new CopyOnWriteArrayList<>();

        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            if ("ACL".equals(Resp.string(args.get(0)))) {
                                return Map.of(
                                        "username",
                                        "worker.atmax",
                                        "expires_at_ms",
                                        5_000L,
                                        "max_expires_at_ms",
                                        5_000L);
                            }
                            if ("FLOW.CLAIM_DUE".equals(Resp.string(args.get(0)))) {
                                claimCalls.incrementAndGet();
                                return List.of();
                            }
                            return "OK";
                        },
                        new JsonCodec(),
                        "worker.atmax");

        try (QueueWorkerSession session =
                new QueueClient(client)
                        .queue("mail")
                        .worker("w")
                        .onLoginExpiring(
                                event -> {
                                    events.add(event);
                                    fired.countDown();
                                })
                        .openSession(job -> "ok")) {
            assertTrue(fired.await(5, TimeUnit.SECONDS));
            assertTrue(session.isDraining());
            assertEquals(new QueueWorkerResult(0, 0, 0, 0, 0), session.runOnce());
            assertEquals(0, claimCalls.get());
            assertEquals(1, events.size());
            assertEquals(LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED, events.get(0).reason());
        }
    }

    @Test
    void workflowWorkerSessionAndRunOnceAsyncDrainAtMaxLifetime() throws Exception {
        CountDownLatch fired = new CountDownLatch(1);
        AtomicInteger claimCalls = new AtomicInteger();
        long base = System.currentTimeMillis();
        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args -> {
                            if ("ACL".equals(Resp.string(args.get(0)))) {
                                return Map.of(
                                        "username",
                                        "worker.wf",
                                        "expires_at_ms",
                                        base + 5_000L,
                                        "max_expires_at_ms",
                                        base + 5_000L);
                            }
                            if ("FLOW.CLAIM_DUE".equals(Resp.string(args.get(0)))) {
                                claimCalls.incrementAndGet();
                                return List.of();
                            }
                            return "OK";
                        },
                        new JsonCodec(),
                        "worker.wf");

        Workflow wf = new WorkflowClient(client).workflow("orders", "paid");
        wf.state("paid", ctx -> Outcomes.complete("done"));

        try (WorkflowWorkerSession session =
                wf.worker("w", List.of("paid"))
                        .onLoginExpiring(event -> fired.countDown())
                        .openSession()) {
            assertTrue(fired.await(5, TimeUnit.SECONDS));
            assertTrue(session.isDraining());
            assertEquals(0, session.runOnce());
            assertEquals(0, claimCalls.get());
        }

        // Also exercise runOnceAsync with login renewal attached.
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            CountDownLatch asyncFired = new CountDownLatch(1);
            int handled =
                    wf.worker("w", List.of("paid"))
                            .onLoginExpiring(event -> asyncFired.countDown())
                            .runOnceAsync(pool)
                            .get(5, TimeUnit.SECONDS);
            assertEquals(0, handled);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void calibrateFromLeaseTokenCalibratesAndIgnoresNonStandardTokens() {
        AtomicLong monoNanos = new AtomicLong(1_000_000_000L);
        long serverNow = 1_750_000_000_000L;
        long skewedWall = serverNow - 300_000L;
        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(
                        args ->
                                Map.of(
                                        "username",
                                        "worker.push",
                                        "expires_at_ms",
                                        serverNow + 4_000L,
                                        "max_expires_at_ms",
                                        serverNow + 60_000L),
                        new RawCodec(),
                        "worker.push");

        FakeScheduler scheduler = new FakeScheduler();
        try (LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        null,
                        LoginRenewalTest::ignoreDrain,
                        scheduler,
                        monoNanos::get,
                        () -> skewedWall,
                        () -> 0.5d)) {
            scheduler.runNext();
            assertEquals(56_000L, scheduler.lastDelayMs());

            // Non-standard opaque tokens are ignored safely.
            renewal.calibrateFromLeaseToken("opaque-token");
            renewal.calibrateFromLeaseToken("w:notanumber:1");
            renewal.calibrateFromLeaseToken("w:12345:1");
            assertEquals(56_000L, scheduler.lastDelayMs());

            // Standard ferricstore2 lease_token format calibrates and reschedules sooner!
            monoNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(200L));
            renewal.calibrateFromLeaseToken("w1:" + (serverNow + 200L) + ":1");
            assertEquals(1_900L, scheduler.lastDelayMs());
        }
    }

    @Test
    void closeDoesNotCancelInFlightRenewRequestAndDiscardsLateOutcomeCleanly() {
        AtomicInteger cancelCalls = new AtomicInteger();
        CancelTrackingFuture inFlight = new CancelTrackingFuture(cancelCalls);
        CommandExecutor asyncExec = new AsyncOnlyExecutor(() -> inFlight);
        List<LoginExpiringEvent> events = new CopyOnWriteArrayList<>();
        AtomicInteger drains = new AtomicInteger();
        FerricStoreClient client =
                FerricStoreClient.fromExecutorForTesting(asyncExec, new RawCodec(), "worker.http");
        FakeScheduler scheduler = new FakeScheduler();
        LoginRenewal renewal =
                LoginRenewal.startForTesting(
                        client,
                        events::add,
                        reason -> drains.incrementAndGet(),
                        scheduler,
                        () -> 0L,
                        () -> 1_000_000L,
                        () -> 0.5d);
        scheduler.runNext();

        // Close while the async ACL RENEW exchange is still in-flight: must NOT cancel it (to
        // avoid tearing down a shared pooled HTTP/1.1 TLS socket on JDK 17).
        renewal.close();
        assertEquals(0, cancelCalls.get(), "close() must not cancel an in-flight ACL RENEW");
        assertFalse(inFlight.isCancelled());

        // Late completion after close() must be discarded cleanly with zero callbacks or drains.
        inFlight.complete(
                Map.of(
                        "username",
                        "worker.http",
                        "expires_at_ms",
                        2_000_000L,
                        "max_expires_at_ms",
                        2_000_000L));
        assertEquals(0, events.size());
        assertEquals(0, drains.get());
        assertEquals(0, scheduler.pendingCount());
        assertFalse(renewal.isActive());

        // Also verify concurrent close racing inside executeAsync() does not cancel the returned
        // future either.
        AtomicInteger raceCancelCalls = new AtomicInteger();
        CancelTrackingFuture racedFuture = new CancelTrackingFuture(raceCancelCalls);
        AtomicReference<LoginRenewal> racedRenewalRef = new AtomicReference<>();
        CommandExecutor racingExec =
                new AsyncOnlyExecutor(
                        () -> {
                            racedRenewalRef.get().close();
                            return racedFuture;
                        });
        FerricStoreClient racingClient =
                FerricStoreClient.fromExecutorForTesting(racingExec, new RawCodec(), "worker.race");
        FakeScheduler racingScheduler = new FakeScheduler();
        LoginRenewal racedRenewal =
                LoginRenewal.startForTesting(
                        racingClient,
                        events::add,
                        reason -> drains.incrementAndGet(),
                        racingScheduler,
                        () -> 0L,
                        () -> 1_000_000L,
                        () -> 0.5d);
        racedRenewalRef.set(racedRenewal);
        racingScheduler.runNext();
        assertEquals(
                0,
                raceCancelCalls.get(),
                "concurrent close during executeAsync must not cancel the dispatched future");
        assertFalse(racedFuture.isCancelled());
    }

    private static void ignoreDrain(String reason) {
        Objects.requireNonNull(reason, "reason");
    }

    private static final class CancelTrackingFuture extends CompletableFuture<Object> {
        private final AtomicInteger cancelCalls;

        private CancelTrackingFuture(AtomicInteger cancelCalls) {
            this.cancelCalls = cancelCalls;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            cancelCalls.incrementAndGet();
            return super.cancel(mayInterruptIfRunning);
        }
    }

    private static final class AsyncOnlyExecutor implements CommandExecutor {
        private final java.util.function.Supplier<CompletableFuture<Object>> supplier;

        private AsyncOnlyExecutor(java.util.function.Supplier<CompletableFuture<Object>> supplier) {
            this.supplier = supplier;
        }

        @Override
        public Object execute(List<Object> args) {
            throw new AssertionError("expected executeAsync");
        }

        @Override
        public CompletableFuture<Object> executeAsync(List<Object> args) {
            return supplier.get();
        }
    }

    private static final class FakeScheduler implements LoginRenewal.Scheduler {
        private final Object lock = new Object();
        private final Deque<ScheduledEntry> queue = new ArrayDeque<>();
        private int totalScheduled;
        private long lastDelayMs = -1L;

        @Override
        public LoginRenewal.Cancellable schedule(Runnable task, long delayMs) {
            synchronized (lock) {
                totalScheduled++;
                lastDelayMs = delayMs;
                ScheduledEntry entry = new ScheduledEntry(task);
                queue.addLast(entry);
                lock.notifyAll();
                return entry;
            }
        }

        @Override
        public void shutdown() {
            synchronized (lock) {
                queue.forEach(ScheduledEntry::cancel);
                queue.clear();
                lock.notifyAll();
            }
        }

        void runNext() {
            ScheduledEntry next = pollNext();
            if (next == null) {
                throw new AssertionError("no pending scheduled renewal task");
            }
            next.task.run();
        }

        void awaitAndRunNext() throws InterruptedException {
            ScheduledEntry next;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            synchronized (lock) {
                while ((next = pollNextLocked()) == null) {
                    long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                    if (remainingMs <= 0L) {
                        throw new AssertionError("timed out waiting for scheduled renewal task");
                    }
                    lock.wait(Math.min(remainingMs, 50L));
                }
            }
            next.task.run();
        }

        private ScheduledEntry pollNext() {
            synchronized (lock) {
                return pollNextLocked();
            }
        }

        private ScheduledEntry pollNextLocked() {
            while (!queue.isEmpty()) {
                ScheduledEntry entry = queue.removeFirst();
                if (!entry.cancelled.get()) {
                    return entry;
                }
            }
            return null;
        }

        int scheduledCount() {
            synchronized (lock) {
                return totalScheduled;
            }
        }

        int pendingCount() {
            synchronized (lock) {
                return (int) queue.stream().filter(entry -> !entry.cancelled.get()).count();
            }
        }

        long lastDelayMs() {
            synchronized (lock) {
                return lastDelayMs;
            }
        }

        private static final class ScheduledEntry implements LoginRenewal.Cancellable {
            private final Runnable task;
            private final AtomicBoolean cancelled = new AtomicBoolean();

            private ScheduledEntry(Runnable task) {
                this.task = task;
            }

            @Override
            public void cancel() {
                cancelled.set(true);
            }
        }
    }
}
