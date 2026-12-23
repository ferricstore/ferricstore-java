package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(20)
final class WorkerDrainTest {
    private static final Duration LONG = Duration.ofSeconds(15);

    private final ExecutorService threads = Executors.newCachedThreadPool();
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch proceed = new CountDownLatch(1);

    @AfterEach
    void stopThreads() {
        proceed.countDown();
        threads.shutdownNow();
    }

    @Test
    void aRunningHandlerMayFinish() throws Exception {
        Server server = new Server("a");
        QueueWorkerSession session = queue(server).openSession(job -> block("ok"));
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(entered);

        Future<WorkerDrainResult> drain = threads.submit(() -> session.drain(LONG));
        server.awaitDraining(drain);
        proceed.countDown();

        assertEquals(new WorkerDrainResult(0, false), get(drain));
        assertEquals(new QueueWorkerResult(1, 1, 0, 0, 0), get(poll));
        assertEquals(List.of("a"), server.ids("FLOW.COMPLETE"));
        assertEquals(List.of(), server.released());
        assertTrue(
                assertThrows(IllegalStateException.class, session::runOnce)
                        .getMessage()
                        .contains("closed"));
    }

    @Test
    void aHandlerStillRunningAtTheTimeoutIsInterruptedAndItsFlowReleased() throws Exception {
        Server server = new Server("a");
        AtomicBoolean interrupted = new AtomicBoolean();
        QueueWorkerSession session =
                queue(server)
                        .openSession(
                                job -> {
                                    entered.countDown();
                                    try {
                                        return proceed.await(15, TimeUnit.SECONDS);
                                    } catch (InterruptedException stopped) {
                                        interrupted.set(true);
                                        throw stopped;
                                    }
                                });
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(entered);

        assertEquals(new WorkerDrainResult(1, true), session.drain(Duration.ZERO, "deploy"));

        assertEquals(new QueueWorkerResult(1, 0, 0, 0, 0), get(poll));
        assertTrue(interrupted.get());
        assertEquals(List.of("a lease-a deploy"), server.released());
        assertEquals(List.of(), server.ids("FLOW.RETRY"));
        assertEquals(List.of(), server.ids("FLOW.COMPLETE"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void whatAHandlerReturnsAfterItsFlowWasReleasedIsDropped(boolean fails) throws Exception {
        Server server = new Server("a");
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch drained = new CountDownLatch(1);
        QueueWorkerSession session =
                queue(server)
                        .openSession(
                                job -> {
                                    inside.countDown();
                                    awaitIgnoringInterrupts(drained);
                                    if (fails) {
                                        throw new IllegalStateException("late");
                                    }
                                    return "late";
                                });
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(inside);

        // The drain does not wait for a handler that ignores its interrupt.
        assertEquals(new WorkerDrainResult(1, true), session.drain(Duration.ZERO));
        drained.countDown();

        assertEquals(new QueueWorkerResult(1, 0, 0, 0, 0), get(poll));
        assertEquals(List.of("a lease-a drain"), server.released());
        assertEquals(List.of(), server.ids("FLOW.RETRY"));
        assertEquals(List.of(), server.ids("FLOW.COMPLETE"));
    }

    @Test
    void aBorrowedThreadIsNotLeftInterrupted() throws Exception {
        ExecutorService borrowed = Executors.newSingleThreadExecutor();
        try {
            Server server = new Server("a");
            QueueWorkerSession session =
                    queue(server)
                            .executor(borrowed)
                            .openSession(
                                    job -> {
                                        entered.countDown();
                                        while (!Thread.currentThread().isInterrupted()) {
                                            Thread.onSpinWait();
                                        }
                                        return "late";
                                    });
            Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
            await(entered);

            session.drain(Duration.ZERO);
            get(poll);

            assertFalse(get(borrowed.submit(() -> Thread.currentThread().isInterrupted())));
        } finally {
            borrowed.shutdownNow();
        }
    }

    @Test
    void flowsNotStartedAreReleasedAtOnceWhileAHandlerRunsOn() throws Exception {
        ExecutorService oneThread = Executors.newSingleThreadExecutor();
        try {
            Server server = new Server("a", "b", "c");
            QueueWorkerSession session =
                    queue(server)
                            .batchSize(3)
                            .concurrency(3)
                            .executor(oneThread)
                            .openSession(job -> block("ok"));
            Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
            await(entered);

            Future<WorkerDrainResult> drain = threads.submit(() -> session.drain(LONG, "deploy"));
            server.awaitCall("FLOW.RELEASE_MANY");
            assertFalse(drain.isDone());
            assertEquals(
                    List.of("b lease-b deploy", "c lease-c deploy"), sorted(server.released()));
            assertEquals(1, server.count("FLOW.RELEASE_MANY"));
            proceed.countDown();

            assertEquals(new WorkerDrainResult(2, false), get(drain));
            assertEquals(new QueueWorkerResult(3, 1, 0, 0, 0), get(poll));
            assertEquals(List.of("a"), server.ids("FLOW.COMPLETE"));
        } finally {
            oneThread.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 15})
    void aClaimAnsweredAfterTheDrainBeganIsReleased(int timeoutSeconds) throws Exception {
        Server server = new Server("a");
        CountDownLatch claiming = new CountDownLatch(1);
        CountDownLatch answer = new CountDownLatch(1);
        server.beforeClaim =
                () -> {
                    claiming.countDown();
                    await(answer);
                };
        AtomicInteger handled = new AtomicInteger();
        QueueWorkerSession session = queue(server).openSession(job -> handled.incrementAndGet());
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(claiming);

        Future<WorkerDrainResult> drain =
                threads.submit(() -> session.drain(Duration.ofSeconds(timeoutSeconds)));
        server.awaitDraining(drain);
        answer.countDown();

        assertEquals(new WorkerDrainResult(1, false), get(drain));
        assertEquals(new QueueWorkerResult(0, 0, 0, 0, 0), get(poll));
        assertEquals(List.of("a lease-a drain"), server.released());
        assertEquals(0, handled.get());
    }

    @Test
    void aDrainingWorkerClaimsNothingMore() throws Exception {
        Server server = new Server("a");
        server.repeatClaims = true;
        WorkflowWorkerSession session =
                workflow(server, "created", context -> block(Outcomes.complete("ok")))
                        .state("charged", context -> Outcomes.complete("ok"))
                        .worker("w", List.of("created", "charged"))
                        .batchSize(5)
                        .openSession();
        Future<Integer> poll = threads.submit(session::runOnce);
        await(entered);

        Future<WorkerDrainResult> drain = threads.submit(() -> session.drain(LONG));
        server.awaitDraining(drain);
        proceed.countDown();

        assertEquals(new WorkerDrainResult(0, false), get(drain));
        assertEquals(1, get(poll));
        assertEquals(1, server.count("FLOW.CLAIM_DUE"));
    }

    @Test
    void aCompletionOnItsWayAtTheTimeoutIsLetThrough() throws Exception {
        Server server = new Server("a");
        server.beforeComplete =
                () -> {
                    entered.countDown();
                    await(proceed);
                };
        QueueWorkerSession session = queue(server).openSession(job -> "ok");
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(entered);

        Future<WorkerDrainResult> drain = threads.submit(() -> session.drain(Duration.ZERO));
        server.awaitDraining(drain);
        proceed.countDown();

        assertEquals(new WorkerDrainResult(0, false), get(drain));
        assertEquals(new QueueWorkerResult(1, 1, 0, 0, 0), get(poll));
        assertEquals(List.of(), server.released());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theLeaseADurableStepRenewedIsTheOneReleased(boolean async) throws Exception {
        Server server = new Server("a");
        CountDownLatch stepped = new CountDownLatch(1);
        CompletableFuture<Outcome> never = new CompletableFuture<>();
        Workflow workflow =
                new Workflow(
                        FerricStoreClient.fromExecutor(server, new StringCodec()),
                        "order",
                        "created");
        if (async) {
            workflow.stateAsync(
                    "created",
                    context -> {
                        context.advance("charged");
                        stepped.countDown();
                        return never;
                    });
        } else {
            workflow.state(
                    "created",
                    context -> {
                        context.advance("charged");
                        stepped.countDown();
                        new CountDownLatch(1).await();
                        return Outcomes.complete("never");
                    });
        }
        WorkflowWorkerSession session = workflow.worker("w", List.of("created")).openSession();
        Future<Integer> poll = threads.submit(session::runOnce);
        await(stepped);

        assertEquals(new WorkerDrainResult(1, true), session.drain(Duration.ZERO));

        assertEquals(0, get(poll));
        assertEquals(List.of("a renewed-a drain"), server.released());
        assertEquals(List.of(), server.ids("FLOW.RETRY"));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void aLeaseThatIsGoneNeedsNothingMore(int flows) throws Exception {
        Server server = new Server("a", "b");
        server.claimLimit = flows;
        server.releaseReply = id -> "a".equals(id) ? "ERR stale flow lease" : null;
        CountDownLatch all = new CountDownLatch(flows);
        QueueWorkerSession session =
                queue(server)
                        .batchSize(flows)
                        .concurrency(flows)
                        .openSession(
                                job -> {
                                    all.countDown();
                                    return proceed.await(15, TimeUnit.SECONDS);
                                });
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(all);

        assertEquals(new WorkerDrainResult(flows - 1, true), session.drain(Duration.ZERO));
        get(poll);
    }

    @Test
    void anotherErrorSurfacesOnceTheRestIsDone() throws Exception {
        ExecutorService oneThread = Executors.newSingleThreadExecutor();
        try {
            Server server = new Server("a", "b");
            server.releaseReply = id -> "ERR unknown command 'FLOW.RELEASE'";
            QueueWorkerSession session =
                    queue(server)
                            .batchSize(2)
                            .concurrency(2)
                            .executor(oneThread)
                            .openSession(job -> block("ok"));
            Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
            await(entered);

            Future<WorkerDrainResult> drain = threads.submit(() -> session.drain(LONG));
            server.awaitCall("FLOW.RELEASE");
            assertFalse(drain.isDone());
            proceed.countDown();

            Exception failure =
                    assertThrows(ExecutionException.class, () -> drain.get(10, TimeUnit.SECONDS));
            assertTrue(failure.getCause().getMessage().contains("unknown command"));
            assertEquals(new QueueWorkerResult(2, 1, 0, 0, 0), get(poll));
            assertThrows(IllegalStateException.class, session::runOnce);
        } finally {
            oneThread.shutdownNow();
        }
    }

    @Test
    void anIdleSessionJustCloses() {
        Server server = new Server();
        QueueWorkerSession session = queue(server).openSession(job -> "ok");

        assertEquals(new WorkerDrainResult(0, false), session.drain());
        assertEquals(new WorkerDrainResult(0, false), session.drain());
        assertThrows(IllegalStateException.class, session::runOnce);
        session.close();
        assertEquals(0, server.count("FLOW.CLAIM_DUE"));
    }

    @Test
    void aDrainRefusesBadArguments() {
        try (QueueWorkerSession session = queue(new Server()).openSession(job -> "ok")) {
            assertThrows(
                    IllegalArgumentException.class, () -> session.drain(Duration.ofMillis(-1)));
            assertThrows(IllegalArgumentException.class, () -> session.drain(LONG, "x".repeat(65)));
            assertThrows(NullPointerException.class, () -> session.drain(null));
            assertEquals(new QueueWorkerResult(0, 0, 0, 0, 0), session.runOnce());
        }
    }

    @Test
    void aHandlerCannotDrainItsOwnWorker() {
        Server server = new Server("a");
        AtomicReference<QueueWorkerSession> own = new AtomicReference<>();
        AtomicReference<Throwable> refused = new AtomicReference<>();
        try (QueueWorkerSession session =
                queue(server)
                        .openSession(
                                job -> {
                                    refused.set(
                                            assertThrows(
                                                    IllegalStateException.class,
                                                    () -> own.get().drain(LONG)));
                                    return "ok";
                                })) {
            own.set(session);
            assertEquals(new QueueWorkerResult(1, 1, 0, 0, 0), session.runOnce());
        }
        assertTrue(refused.get().getMessage().contains("handler"));
    }

    @Test
    void anInterruptedDrainHandsBackWhatStillRuns() throws Exception {
        Server server = new Server("a");
        QueueWorkerSession session = queue(server).openSession(job -> block("ok"));
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(entered);

        Future<Boolean> drain =
                threads.submit(
                        () -> {
                            Thread.currentThread().interrupt();
                            assertEquals(new WorkerDrainResult(1, true), session.drain(LONG));
                            return Thread.currentThread().isInterrupted();
                        });

        assertTrue(get(drain));
        get(poll);
        assertEquals(List.of("a lease-a drain"), server.released());
    }

    @Test
    void closeAfterADrainDoesNotWaitForAHandlerThatIgnoresItsInterrupt() throws Exception {
        Server server = new Server("a");
        QueueWorkerSession session =
                queue(server)
                        .openSession(
                                job -> {
                                    entered.countDown();
                                    awaitIgnoringInterrupts(proceed);
                                    return "late";
                                });
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(entered);

        session.drain(Duration.ZERO);
        assertFalse(session.close(LONG));

        assertFalse(poll.isDone());
    }

    @Test
    void concurrentDrainsWaitForRunningFlowReleasesInsteadOfReturningCleanEarly() throws Exception {
        Server server = new Server("a");
        CountDownLatch releaseEntered = new CountDownLatch(1);
        CountDownLatch allowRelease = new CountDownLatch(1);
        server.beforeRelease =
                () -> {
                    releaseEntered.countDown();
                    await(allowRelease);
                };
        QueueWorkerSession session =
                queue(server)
                        .openSession(
                                job -> {
                                    entered.countDown();
                                    awaitIgnoringInterrupts(proceed);
                                    return "late";
                                });
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(entered);

        Future<WorkerDrainResult> waitingDrain =
                threads.submit(() -> session.drain(LONG, "deploy"));
        server.awaitDraining(waitingDrain);

        Future<WorkerDrainResult> expiringDrain =
                threads.submit(() -> session.drain(Duration.ZERO, "deploy"));
        await(releaseEntered);

        Future<WorkerDrainResult> lateDrain = threads.submit(() -> session.drain(LONG, "deploy"));
        Thread.sleep(50);
        assertFalse(
                waitingDrain.isDone(),
                "waiting drain must not return before expiring drain finishes FLOW.RELEASE");
        assertFalse(
                lateDrain.isDone(),
                "late drain must not return before expiring drain finishes FLOW.RELEASE");

        allowRelease.countDown();

        assertEquals(new WorkerDrainResult(1, true), get(expiringDrain));
        assertEquals(new WorkerDrainResult(1, true), get(waitingDrain));
        assertEquals(new WorkerDrainResult(1, true), get(lateDrain));
        assertEquals(List.of("a lease-a deploy"), server.released());

        proceed.countDown();
        assertEquals(new QueueWorkerResult(1, 0, 0, 0, 0), get(poll));
    }

    @Test
    void concurrentDrainAndCloseTimeoutStillExpiresAndReleasesRunningFlow() throws Exception {
        Server server = new Server("a");
        QueueWorkerSession session =
                queue(server)
                        .openSession(
                                job -> {
                                    entered.countDown();
                                    awaitIgnoringInterrupts(proceed);
                                    return "late";
                                });
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(entered);

        Future<WorkerDrainResult> drain = threads.submit(() -> session.drain(LONG, "deploy"));
        server.awaitDraining(drain);

        assertFalse(session.close(Duration.ZERO));
        assertEquals(new WorkerDrainResult(1, true), get(drain));
        assertEquals(List.of("a lease-a deploy"), server.released());

        proceed.countDown();
        ExecutionException pollFailure = assertThrows(ExecutionException.class, () -> get(poll));
        assertTrue(pollFailure.getCause() instanceof CancellationException);
    }

    @Test
    void drainAfterTimedOutCloseStillReleasesStillRunningFlow() throws Exception {
        Server server = new Server("a");
        QueueWorkerSession session =
                queue(server)
                        .openSession(
                                job -> {
                                    entered.countDown();
                                    awaitIgnoringInterrupts(proceed);
                                    return "late";
                                });
        Future<QueueWorkerResult> poll = threads.submit(session::runOnce);
        await(entered);

        assertFalse(session.close(Duration.ZERO));
        assertEquals(new WorkerDrainResult(1, true), session.drain(Duration.ZERO, "deploy"));
        assertEquals(List.of("a lease-a deploy"), server.released());

        proceed.countDown();
        ExecutionException pollFailure = assertThrows(ExecutionException.class, () -> get(poll));
        assertTrue(pollFailure.getCause() instanceof CancellationException);
    }

    private <T> T block(T result) throws InterruptedException {
        entered.countDown();
        assertTrue(proceed.await(15, TimeUnit.SECONDS));
        return result;
    }

    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
        while (true) {
            try {
                latch.await();
                return;
            } catch (InterruptedException ignored) {
                // This handler does not stop when asked to.
            }
        }
    }

    private static QueueWorker queue(Server server) {
        return new Queue(FerricStoreClient.fromExecutor(server), "email", "queued")
                .worker("w")
                .batchSize(1);
    }

    private static Workflow workflow(Server server, String state, WorkflowHandler handler) {
        return new Workflow(FerricStoreClient.fromExecutor(server), "order", state)
                .state(state, handler);
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException failure) {
            throw new AssertionError(failure);
        }
    }

    private static <T> T get(Future<T> future) throws Exception {
        return future.get(10, TimeUnit.SECONDS);
    }

    private static List<String> sorted(List<String> values) {
        return values.stream().sorted().toList();
    }

    private static Map<Object, Object> flow(String id) {
        return Resp.testMap(
                "id",
                id,
                "type",
                "test",
                "state",
                "running",
                "run_state",
                "created",
                "partition_key",
                "p1",
                "lease_token",
                "lease-" + id,
                "fencing_token",
                1L,
                "version",
                1L);
    }

    /** Answers claims from a fixed list and records every command. */
    private static final class Server implements CommandExecutor {
        private final List<Map<Object, Object>> due;
        private final List<List<Object>> calls = new ArrayList<>();
        private int claimLimit = Integer.MAX_VALUE;
        private boolean repeatClaims;
        private Runnable beforeClaim = Thread::onSpinWait;
        private Runnable beforeComplete = Thread::onSpinWait;
        private Runnable beforeRelease = Thread::onSpinWait;
        private Function<String, String> releaseReply = id -> null;

        private Server(String... ids) {
            this.due = new ArrayList<>(Stream.of(ids).map(WorkerDrainTest::flow).toList());
        }

        @Override
        public Object execute(List<Object> args) {
            record(args);
            String command = Resp.string(args.get(0));
            switch (command) {
                case "FLOW.CLAIM_DUE" -> {
                    beforeClaim.run();
                    return claim(((Number) after(args, "LIMIT")).intValue());
                }
                case "FLOW.COMPLETE" -> beforeComplete.run();
                case "FLOW.RELEASE" -> {
                    beforeRelease.run();
                    String error = releaseReply.apply(Resp.string(args.get(1)));
                    if (error != null) {
                        throw new FerricStoreException(error);
                    }
                }
                case "FLOW.RELEASE_MANY" -> {
                    return items(args).stream()
                            .map(
                                    item -> {
                                        String error = releaseReply.apply(item.get(0));
                                        return error == null
                                                ? (Object) "OK"
                                                : List.of("error", error);
                                    })
                            .toList();
                }
                case "FLOW.STEP_CONTINUE" -> {
                    String id = Resp.string(args.get(1));
                    return List.of(id, "p1", "renewed-" + id, 2L);
                }
                default -> {
                    return "OK";
                }
            }
            return "OK";
        }

        private void record(List<Object> args) {
            synchronized (calls) {
                calls.add(List.copyOf(args));
                calls.notifyAll();
            }
        }

        private Object claim(int limit) {
            synchronized (calls) {
                int taken = Math.min(Math.min(limit, claimLimit), due.size());
                List<Map<Object, Object>> jobs = new ArrayList<>(due.subList(0, taken));
                if (!repeatClaims) {
                    due.subList(0, taken).clear();
                }
                return jobs;
            }
        }

        private int count(String command) {
            synchronized (calls) {
                return (int) calls.stream().filter(call -> command.equals(call.get(0))).count();
            }
        }

        private List<String> ids(String command) {
            synchronized (calls) {
                return calls.stream()
                        .filter(call -> command.equals(call.get(0)))
                        .map(call -> Resp.string(call.get(1)))
                        .toList();
            }
        }

        /** Each release as "id lease reason", single or many. */
        private List<String> released() {
            synchronized (calls) {
                List<String> released = new ArrayList<>();
                for (List<Object> call : calls) {
                    if ("FLOW.RELEASE".equals(call.get(0))) {
                        released.add(call.get(1) + " " + call.get(2) + " " + after(call, "REASON"));
                    } else if ("FLOW.RELEASE_MANY".equals(call.get(0))) {
                        items(call)
                                .forEach(
                                        item ->
                                                released.add(
                                                        item.get(0)
                                                                + " "
                                                                + item.get(2)
                                                                + " "
                                                                + after(call, "REASON")));
                    }
                }
                return released;
            }
        }

        private void awaitCall(String command) throws InterruptedException {
            synchronized (calls) {
                while (count(command) == 0) {
                    calls.wait(10);
                }
            }
        }

        /** Gives a drain that was just submitted time to begin. */
        private void awaitDraining(Future<?> drain) throws InterruptedException {
            Thread.sleep(100);
            assertFalse(drain.isDone());
        }

        private static List<List<String>> items(List<Object> call) {
            List<Object> values = call.subList(call.indexOf("ITEMS") + 1, call.size());
            List<List<String>> items = new ArrayList<>();
            for (int index = 0; index < values.size(); index += 4) {
                items.add(
                        List.of(
                                String.valueOf(values.get(index)),
                                String.valueOf(values.get(index + 1)),
                                String.valueOf(values.get(index + 2))));
            }
            return items;
        }

        private static Object after(List<Object> call, String option) {
            return call.get(call.indexOf(option) + 1);
        }
    }
}
