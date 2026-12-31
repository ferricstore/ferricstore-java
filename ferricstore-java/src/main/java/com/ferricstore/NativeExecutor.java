package com.ferricstore;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

/**
 * The connection behind a client with a {@code ferric://} or {@code ferrics://} address. All
 * commands of all threads share it, and a slow answer does not hold up the others.
 *
 * <p>{@link FerricStoreClient#connect(String)} makes one for you. Make it yourself to put something
 * around every command, such as logging, or to send commands without a client.
 *
 * <p>When the connection is lost, the commands that were on their way throw a {@link
 * NativeProtocolException}, since nobody knows whether the server did them. The next command opens
 * a new connection; it throws when the server cannot be reached, and the one after it tries again.
 * What belongs to one connection ends with it: transactions, subscriptions and pushed Flows.
 *
 * <p>Measure how long each command takes:
 *
 * <pre>{@code
 * NativeExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
 * FerricStoreClient measured = FerricStoreClient.fromExecutor(command -> {
 *     long start = System.nanoTime();
 *     Object answer = connection.execute(command);
 *     System.out.println(command.get(0) + " took " + (System.nanoTime() - start) / 1_000 + " us");
 *     return answer;
 * });
 * measured.get("order-1001", "customer-7");
 * connection.close();
 * }</pre>
 */
public final class NativeExecutor implements SessionCommandExecutor, SessionExecutorFactory {
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(30);
    private static final int DATA_LANES = 32;
    private static final int MAX_PIPELINE_COMMANDS = 1_024;
    private static final int MAX_REQUEST_BYTES = 64 * 1024 * 1024;
    // More than the names, numbers and keys the codecs add around a value or a command.
    private static final int PIPELINE_VALUE_OVERHEAD_BYTES = 32;
    private static final int PIPELINE_COMMAND_OVERHEAD_BYTES = 256;
    private static final int MAX_BUFFERED_EVENTS = 1_024;
    private static final Object CLOSED_EVENT = new Object();
    private static final String GOAWAY_MESSAGE = "native connection is draining after GOAWAY";
    private static final int MAX_GOAWAY_RETRIES = 3;
    private static final long GOAWAY_BACKOFF_BASE_MS = 10L;
    private static final Set<String> DEDICATED_SESSION_COMMANDS =
            Set.of(
                    "AUTH",
                    "DISCARD",
                    "EXEC",
                    "HELLO",
                    "MULTI",
                    "PSUBSCRIBE",
                    "PUNSUBSCRIBE",
                    "QUIT",
                    "RESET",
                    "SELECT",
                    "SSUBSCRIBE",
                    "SUBSCRIBE",
                    "SUNSUBSCRIBE",
                    "UNSUBSCRIBE",
                    "UNWATCH",
                    "WATCH");

    /** How long the write of a request may still take after its caller gave up on it. */
    private static final Duration ABANDONED_WRITE_GRACE = Duration.ofMillis(250);

    private final Socket socket;
    private final InputStream input;
    private final OutputStream output;
    private final Object writeLock = new Object();
    private final ExecutorService writeExecutor;
    private final ExecutorService reconnectExecutor;
    private final ScheduledExecutorService retryExecutor;
    private final AtomicLong requestIds = new AtomicLong();
    private final AtomicLong pushSubscriptionIds = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean draining = new AtomicBoolean();
    private final AtomicBoolean transportRetired = new AtomicBoolean();
    private final AtomicReference<RuntimeException> terminationFailure = new AtomicReference<>();
    // The connection that took the place of a lost or draining one. Only the first executor makes
    // replacements, so many losses in a row do not build a chain.
    private final AtomicReference<CompletableFuture<NativeExecutor>> replacement =
            new AtomicReference<>();
    private final NativeExecutor root;
    private final Set<NativeExecutor> replacements = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean initialized = new AtomicBoolean();
    private final CountDownLatch dataWriteStarted = new CountDownLatch(1);
    private final ConcurrentHashMap<Long, PendingRequest> pending = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, FlowPushSubscription> pushSubscriptions =
            new ConcurrentHashMap<>();
    private final Set<RetryOperation<?>> retryOperations;
    private final NativeResponseAssembler assembler =
            new NativeResponseAssembler(
                    NativeProtocol.DEFAULT_MAX_RESPONSE_BYTES,
                    NativeProtocol.DEFAULT_MAX_RESPONSE_CHUNKS);
    private final NativeEndpoint endpoint;
    private final NativeTransportOptions transportOptions;
    private final Semaphore pendingSlots;
    private final WaitingLanes waitingLanes = new WaitingLanes(DATA_LANES + 1L);
    private final LongSupplier nanoTime;
    private final Duration requestTimeout;
    private final boolean dedicatedSession;
    private final Thread readerThread;
    private final BlockingQueue<Object> events = new ArrayBlockingQueue<>(MAX_BUFFERED_EVENTS);
    private final AtomicReference<RuntimeException> eventFailure = new AtomicReference<>();

    private final AtomicInteger maxRequestFrameBytes =
            new AtomicInteger(NativeProtocol.DEFAULT_MAX_REQUEST_FRAME_BYTES);
    private final AtomicInteger declaredMaxRequestFrameBytes = new AtomicInteger();
    private final AtomicInteger maxFrameBytes =
            new AtomicInteger(NativeProtocol.DEFAULT_MAX_RESPONSE_BYTES);
    private final AtomicReference<NegotiatedCapabilities> negotiatedCapabilities =
            new AtomicReference<>();
    private final AtomicReference<ServerClockSample> observedServerClock = new AtomicReference<>();
    private final AtomicBoolean authenticated = new AtomicBoolean();
    private final Set<SessionOpening> sessionOpenings = new HashSet<>();

    private NativeExecutor(
            NativeEndpoint endpoint,
            NativeTransportOptions transportOptions,
            boolean dedicatedSession)
            throws IOException {
        this(endpoint, transportOptions, dedicatedSession, System::nanoTime, REQUEST_TIMEOUT);
    }

    private NativeExecutor(
            NativeEndpoint endpoint,
            NativeTransportOptions transportOptions,
            boolean dedicatedSession,
            LongSupplier nanoTime)
            throws IOException {
        this(endpoint, transportOptions, dedicatedSession, nanoTime, REQUEST_TIMEOUT);
    }

    private NativeExecutor(
            NativeEndpoint endpoint,
            NativeTransportOptions transportOptions,
            boolean dedicatedSession,
            LongSupplier nanoTime,
            Duration requestTimeout)
            throws IOException {
        this(endpoint, transportOptions, dedicatedSession, nanoTime, requestTimeout, null, null);
    }

    private NativeExecutor(
            NativeEndpoint endpoint,
            NativeTransportOptions transportOptions,
            boolean dedicatedSession,
            LongSupplier nanoTime,
            Duration requestTimeout,
            SessionOpening opening,
            NativeExecutor root)
            throws IOException {
        this.endpoint = endpoint;
        this.transportOptions = transportOptions;
        this.pendingSlots = new Semaphore(transportOptions.maxPendingRequests());
        this.nanoTime = Objects.requireNonNull(nanoTime, "nano time");
        this.requestTimeout = requirePositiveTimeout(requestTimeout);
        this.dedicatedSession = dedicatedSession;
        this.root = root == null ? this : root;
        this.retryOperations = root == null ? ConcurrentHashMap.newKeySet() : root.retryOperations;
        Socket connected = connectSocket(endpoint, transportOptions.sslContext(), opening);
        this.socket = connected;
        try {
            this.input = connected.getInputStream();
            this.output = connected.getOutputStream();
        } catch (IOException | RuntimeException error) {
            try {
                connected.close();
            } catch (IOException closeError) {
                error.addSuppressed(closeError);
            }
            throw error;
        }
        this.writeExecutor = Executors.newSingleThreadExecutor(NativeExecutor::writerThread);
        this.reconnectExecutor =
                root == null
                        ? Executors.newSingleThreadExecutor(NativeExecutor::reconnectThread)
                        : root.reconnectExecutor;
        this.retryExecutor = root == null ? retryExecutor() : root.retryExecutor;
        this.readerThread = new Thread(() -> readLoop(this.input), "ferricstore-native-reader");
        this.readerThread.setDaemon(true);
        if (opening != null) {
            opening.attachExecutor(this);
        }
        this.readerThread.start();
    }

    /**
     * Opens a connection with the native protocol and the default settings, and signs in when the
     * address has a user name and password.
     *
     * <pre>{@code
     * try (NativeExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388")) {
     *     connection.execute(List.of("PING"));
     * }
     * }</pre>
     *
     * @param uri {@code ferric://[user:password@]host[:port]}, or {@code ferrics://} for TLS; the
     *     default port is 6388
     * @return the open connection; close it when you are done
     * @throws NativeProtocolException if the server cannot be reached within 10 seconds or does not
     *     speak this protocol
     * @throws IllegalArgumentException if the address is not valid
     */
    public static NativeExecutor connect(String uri) {
        return connectWithOptions(uri, NativeTransportOptions.defaults());
    }

    /**
     * Opens a connection over TLS with your own certificates, for example those of your company's
     * certificate authority.
     *
     * <pre>{@code
     * SSLContext trust = SSLContext.getDefault();
     * try (NativeExecutor connection =
     *         NativeExecutor.connect("ferrics://flows.example.com:6388", trust)) {
     *     connection.execute(List.of("PING"));
     * }
     * }</pre>
     *
     * @param uri the address, starting with {@code ferrics://}
     * @param sslContext the TLS settings, or {@code null} for the certificates of the Java runtime
     * @return the open connection; close it when you are done
     * @throws NativeProtocolException if the server cannot be reached or its certificate is not
     *     trusted
     * @throws IllegalArgumentException if the address is not valid
     */
    public static NativeExecutor connect(String uri, SSLContext sslContext) {
        NativeTransportOptions.Builder options = NativeTransportOptions.builder();
        if (sslContext != null) {
            options.sslContext(sslContext);
        }
        return connectWithOptions(uri, options.build());
    }

    /**
     * Opens a connection with the native protocol and your own settings.
     *
     * <pre>{@code
     * NativeTransportOptions options =
     *         NativeTransportOptions.builder().maxPendingRequests(4_096).build();
     * try (NativeExecutor connection =
     *         NativeExecutor.connectWithOptions("ferric://127.0.0.1:6388", options)) {
     *     connection.execute(List.of("PING"));
     * }
     * }</pre>
     *
     * @param uri {@code ferric://[user:password@]host[:port]}, or {@code ferrics://} for TLS
     * @param transportOptions certificates and how many commands may wait for an answer
     * @return the open connection; close it when you are done
     * @throws NativeProtocolException if the server cannot be reached or does not speak this
     *     protocol
     * @throws IllegalArgumentException if the address is not valid
     */
    public static NativeExecutor connectWithOptions(
            String uri, NativeTransportOptions transportOptions) {
        return connectWithOptions(uri, transportOptions, System::nanoTime);
    }

    static NativeExecutor connectWithOptions(
            String uri, NativeTransportOptions transportOptions, LongSupplier nanoTime) {
        return connectWithOptions(uri, transportOptions, nanoTime, REQUEST_TIMEOUT);
    }

    static NativeExecutor connectWithOptions(
            String uri,
            NativeTransportOptions transportOptions,
            LongSupplier nanoTime,
            Duration requestTimeout) {
        Objects.requireNonNull(transportOptions, "native transport options");
        NativeEndpoint endpoint = NativeEndpoint.parse(uri);
        try {
            NativeExecutor executor =
                    new NativeExecutor(endpoint, transportOptions, false, nanoTime, requestTimeout);
            try {
                executor.initialize();
                return executor;
            } catch (RuntimeException error) {
                executor.close();
                throw error;
            }
        } catch (IOException error) {
            throw new NativeProtocolException(
                    "failed to connect to FerricStore native endpoint", error);
        }
    }

    /**
     * What the server said it can do when the connection was opened.
     *
     * <pre>{@code
     * try (NativeExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388")) {
     *     if (connection.negotiatedCapabilities().claimPreference()) {
     *         System.out.println("workers can prefer their own partitions");
     *     }
     * }
     * }</pre>
     *
     * @return the server's capabilities
     */
    public NegotiatedCapabilities negotiatedCapabilities() {
        NegotiatedCapabilities current = negotiatedCapabilities.get();
        if (current == null) {
            throw new IllegalStateException("FerricStore HELLO negotiation is not complete");
        }
        return current;
    }

    String username() {
        return endpoint.username();
    }

    ServerClockSample observedServerClock() {
        return observedServerClock.get();
    }

    void runWithWriteLockForTesting(Runnable action) {
        Objects.requireNonNull(action, "action");
        synchronized (writeLock) {
            action.run();
        }
    }

    boolean awaitDataWriteStartedForTesting(Duration timeout) {
        try {
            return dataWriteStarted.await(durationToNanos(timeout), TimeUnit.NANOSECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    void setSendBufferSizeForTesting(int bytes) throws IOException {
        socket.setSendBufferSize(bytes);
    }

    @Override
    public SessionCommandExecutor openSession() {
        SessionOpening opening = beginSessionOpening();
        NativeExecutor session = null;
        boolean published = false;
        try {
            session =
                    new NativeExecutor(
                            endpoint,
                            transportOptions,
                            true,
                            nanoTime,
                            requestTimeout,
                            opening,
                            null);
            session.initialize();
            if (!publishSessionOpening(opening)) {
                throw NativeProtocolException.notSent("native connection is closed");
            }
            published = true;
            return session;
        } catch (IOException error) {
            if (closed.get() || opening.cancelled()) {
                throw NativeProtocolException.notSent("native connection is closed", error);
            }
            throw new NativeProtocolException(
                    "failed to open dedicated FerricStore native session", error);
        } catch (RuntimeException error) {
            if (closed.get() || opening.cancelled()) {
                throw NativeProtocolException.notSent("native connection is closed", error);
            }
            throw error;
        } finally {
            if (!published) {
                removeSessionOpening(opening);
                if (session != null) {
                    closeUnpublishedSession(session);
                }
            }
        }
    }

    private static void closeUnpublishedSession(NativeExecutor session) {
        if (!session.closed.get()) {
            session.close();
        }
    }

    private SessionOpening beginSessionOpening() {
        synchronized (sessionOpenings) {
            if (closed.get()) {
                throw NativeProtocolException.notSent("native connection is closed");
            }
            SessionOpening opening = new SessionOpening();
            sessionOpenings.add(opening);
            return opening;
        }
    }

    private boolean publishSessionOpening(SessionOpening opening) {
        synchronized (sessionOpenings) {
            if (closed.get() || opening.cancelled()) {
                return false;
            }
            sessionOpenings.remove(opening);
            return true;
        }
    }

    private void removeSessionOpening(SessionOpening opening) {
        synchronized (sessionOpenings) {
            sessionOpenings.remove(opening);
        }
    }

    private void cancelSessionOpenings() {
        SessionOpening[] openings;
        synchronized (sessionOpenings) {
            openings = sessionOpenings.toArray(SessionOpening[]::new);
        }
        for (SessionOpening opening : openings) {
            opening.cancel();
        }
    }

    @Override
    public Object execute(List<Object> args) {
        return AsyncFutures.await(
                executeAsync(args),
                error ->
                        new NativeProtocolException(
                                "native request was interrupted after sending; outcome is unknown",
                                error));
    }

    @Override
    public CompletableFuture<Object> executeAsync(List<Object> args) {
        return executeWithTimeoutAsync(args, null);
    }

    Object executeWithTimeout(List<Object> args, Duration timeout) {
        return AsyncFutures.await(
                executeWithTimeoutAsync(args, timeout),
                error ->
                        new NativeProtocolException(
                                "native request was interrupted after sending; outcome is unknown",
                                error));
    }

    CompletableFuture<Object> executeWithTimeoutAsync(List<Object> args, Duration timeout) {
        PreparedSingleStep step;
        try {
            step = prepareSingleStep(args);
        } catch (RuntimeException failure) {
            return AsyncFutures.failed(notSent("failed to prepare native command", failure));
        }
        Duration effective = timeout == null ? step.timeout() : timeout;
        return requestWithRetryAsync(
                step.opcode(), step.laneId(), step.body(), step.flags(), deadlineAfter(effective));
    }

    /**
     * Sends several commands together and returns their answers in the same order.
     *
     * <p>Up to 1,024 commands travel in one message; more are sent as several messages, one after
     * the other. A command that asks the server to wait, such as a claim with {@code blockMs},
     * travels alone, so its wait does not use up the time of the others. The commands are
     * independent: one that is refused does not undo or stop the others.
     *
     * <pre>{@code
     * try (NativeExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388")) {
     *     connection.pipeline(List.of(
     *             List.of("SET", "stock:pen", "12"),
     *             List.of("SET", "stock:ink", "3")));
     * }
     * }</pre>
     *
     * @param commands the commands, each a name with its arguments
     * @return one answer for each command, in the order of the commands
     * @throws FerricStoreException the first refusal, after the other commands of the same message
     *     were carried out
     */
    @Override
    public List<Object> pipeline(List<List<Object>> commands) {
        return AsyncFutures.await(
                pipelineAsync(commands),
                error ->
                        new NativeProtocolException(
                                "native pipeline was interrupted after sending; outcome is unknown",
                                error));
    }

    private static boolean waitsOnServer(List<Object> command) {
        return !BlockingBudget.NONE.equals(blockingBudget(command));
    }

    static BlockingBudget blockingBudget(List<Object> command) {
        if (command == null || command.isEmpty()) {
            return BlockingBudget.NONE;
        }
        List<Object> effective = command;
        while (effective.size() > 1
                && "COMMAND_EXEC".equalsIgnoreCase(commandToken(effective.get(0)))) {
            effective = effective.subList(1, effective.size());
        }
        if (effective.size() < 3) {
            return BlockingBudget.NONE;
        }
        String name = commandToken(effective.get(0));
        if (name == null || name.isBlank()) {
            return BlockingBudget.NONE;
        }
        return BlockingBudget.of(
                name.toUpperCase(Locale.ROOT), effective.subList(1, effective.size()));
    }

    private static String commandToken(Object value) {
        if (value instanceof String text) {
            return text;
        }
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return null;
    }

    private Duration effectiveRequestTimeout(List<Object> command) {
        BlockingBudget budget = blockingBudget(command);
        if (budget.disableDefault()) {
            return null;
        }
        try {
            return requestTimeout.plus(budget.extension());
        } catch (ArithmeticException error) {
            return null;
        }
    }

    @Override
    public CompletableFuture<List<Object>> pipelineAsync(List<List<Object>> commands) {
        Objects.requireNonNull(commands, "commands");
        if (commands.isEmpty()) {
            return CompletableFuture.completedFuture(List.of());
        }
        if (draining.get() && !dedicatedSession) {
            List<List<Object>> snapshot;
            try {
                snapshot = validateAndSnapshotPipeline(commands);
            } catch (RuntimeException failure) {
                return AsyncFutures.failed(notSent("failed to prepare native pipeline", failure));
            }
            if (isClosed()) {
                return AsyncFutures.failed(
                        NativeProtocolException.notSent("native connection is closed"));
            }
            return pipelineOnReplacementAsync(snapshot, 0);
        }
        List<PipelineStep> steps;
        try {
            steps = preparePipelineSteps(commands);
        } catch (RuntimeException failure) {
            return AsyncFutures.failed(notSent("failed to prepare native pipeline", failure));
        }
        List<Object> results = new ArrayList<>(commands.size());
        CompletableFuture<Void> sequence = CompletableFuture.completedFuture(null);
        for (PipelineStep step : steps) {
            sequence =
                    AsyncFutures.compose(
                            sequence,
                            ignored ->
                                    AsyncFutures.map(
                                            executePipelineStep(step),
                                            values -> {
                                                results.addAll(values);
                                                return null;
                                            }));
        }
        return AsyncFutures.map(
                sequence,
                ignored -> java.util.Collections.unmodifiableList(new ArrayList<>(results)));
    }

    private List<List<Object>> validateAndSnapshotPipeline(List<List<Object>> commands) {
        List<List<Object>> snapshot = new ArrayList<>(commands.size());
        for (List<Object> command : commands) {
            List<Object> copy = List.copyOf(validatedCommand(command));
            prepareCommand(copy, false);
            snapshot.add(copy);
        }
        return List.copyOf(snapshot);
    }

    private CompletableFuture<List<Object>> pipelineOnReplacementAsync(
            List<List<Object>> commands, int goAwayRetries) {
        CompletableFuture<List<Object>> result = new CompletableFuture<>();
        Long deadlineNanos = deadlineAfter(requestTimeout);
        pipelineOnReplacementAttempt(commands, goAwayRetries, deadlineNanos, result);
        return result;
    }

    private void pipelineOnReplacementAttempt(
            List<List<Object>> commands,
            int goAwayRetries,
            Long deadlineNanos,
            CompletableFuture<List<Object>> result) {
        if (result.isDone()) {
            return;
        }
        Long remaining = remainingNanos(deadlineNanos);
        if (remaining != null && remaining <= 0) {
            result.completeExceptionally(requestTimeoutBeforeSend());
            return;
        }
        CompletableFuture<NativeExecutor> waitForReplacement = replacementAsync().copy();
        if (remaining != null) {
            waitForReplacement.orTimeout(remaining, TimeUnit.NANOSECONDS);
        }
        AtomicReference<CompletableFuture<List<Object>>> delegated = new AtomicReference<>();
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        CompletableFuture<List<Object>> current = delegated.get();
                        if (current != null) {
                            current.cancel(false);
                        }
                        waitForReplacement.cancel(false);
                    }
                });
        waitForReplacement.whenComplete(
                (next, failure) -> {
                    if (failure != null) {
                        Throwable error = AsyncFutures.unwrap(failure);
                        if (error instanceof TimeoutException) {
                            result.completeExceptionally(requestTimeoutBeforeSend(error));
                        } else if (error instanceof NativeProtocolException protocol) {
                            result.completeExceptionally(protocol.asNotSent());
                        } else {
                            result.completeExceptionally(
                                    NativeProtocolException.notSent(
                                            "failed to reconnect native connection", error));
                        }
                        return;
                    }
                    if (isClosed()) {
                        result.completeExceptionally(
                                NativeProtocolException.notSent("native connection is closed"));
                        return;
                    }
                    if (next.draining.get()) {
                        if (goAwayRetries >= MAX_GOAWAY_RETRIES || deadlineExpired(deadlineNanos)) {
                            result.completeExceptionally(
                                    NativeProtocolException.notSent(GOAWAY_MESSAGE));
                            return;
                        }
                        pipelineOnReplacementAttempt(
                                commands, goAwayRetries + 1, deadlineNanos, result);
                        return;
                    }
                    CompletableFuture<List<Object>> current = next.pipelineAsync(commands);
                    delegated.set(current);
                    if (result.isCancelled()) {
                        current.cancel(false);
                        return;
                    }
                    current.whenComplete(
                            (response, currentFailure) -> {
                                if (currentFailure != null) {
                                    result.completeExceptionally(
                                            AsyncFutures.unwrap(currentFailure));
                                } else {
                                    result.complete(response);
                                }
                            });
                });
    }

    private List<PipelineStep> preparePipelineSteps(List<List<Object>> commands) {
        List<PipelineStep> steps = new ArrayList<>();
        if (dedicatedSession) {
            for (List<Object> command : commands) {
                steps.add(prepareSingleStep(command));
            }
            return steps;
        }
        int start = 0;
        for (int index = 0; index < commands.size(); index++) {
            if (waitsOnServer(commands.get(index))) {
                appendNonBlockingSteps(steps, commands.subList(start, index));
                steps.add(prepareSingleStep(commands.get(index)));
                start = index + 1;
            }
        }
        appendNonBlockingSteps(steps, commands.subList(start, commands.size()));
        return steps;
    }

    private void appendNonBlockingSteps(List<PipelineStep> steps, List<List<Object>> segment) {
        int end;
        for (int start = 0; start < segment.size(); start = end) {
            end = pipelineBatchEnd(segment, start);
            steps.add(preparePipelineBatch(segment.subList(start, end)));
        }
    }

    private PreparedSingleStep prepareSingleStep(List<Object> command) {
        PreparedCommand prepared = prepareCommand(command, true);
        byte[] body =
                prepared.flags() != 0
                        ? (byte[]) prepared.payload()
                        : encodeRequestBody(prepared.payload());
        validateRequestBody(body);
        boolean waits = !dedicatedSession && waitsOnServer(command);
        return new PreparedSingleStep(
                prepared.opcode(),
                waits ? waitingLane(prepared.laneId()) : prepared.laneId(),
                body,
                prepared.flags(),
                effectiveRequestTimeout(command));
    }

    private CompletableFuture<List<Object>> executePipelineStep(PipelineStep step) {
        if (step instanceof PreparedSingleStep single) {
            return AsyncFutures.map(
                    requestWithRetryAsync(
                            single.opcode(),
                            single.laneId(),
                            single.body(),
                            single.flags(),
                            deadlineAfter(single.timeout())),
                    java.util.Collections::singletonList);
        }
        return executePipelineBatch((PreparedPipelineBatch) step);
    }

    /** Ends a batch where the server's command limit or frame limit would be passed. */
    private int pipelineBatchEnd(List<List<Object>> commands, int start) {
        int last = Math.min(start + MAX_PIPELINE_COMMANDS, commands.size());
        int frameLimit = effectiveMaxRequestFrameBytes();
        long bytes = NativeProtocol.HEADER_BYTES + PIPELINE_COMMAND_OVERHEAD_BYTES;
        for (int index = start; index < last; index++) {
            bytes += PIPELINE_COMMAND_OVERHEAD_BYTES + encodedBytesAtMost(commands.get(index));
            if (bytes > frameLimit && index > start) {
                return index;
            }
        }
        return last;
    }

    int maxRequestFrameBytesForTesting() {
        return effectiveMaxRequestFrameBytes();
    }

    private int effectiveMaxRequestFrameBytes() {
        CompletableFuture<NativeExecutor> nextFuture = replacement.get();
        if (nextFuture != null && nextFuture.isDone() && !nextFuture.isCompletedExceptionally()) {
            NativeExecutor next = nextFuture.join();
            if (next != null) {
                return next.effectiveMaxRequestFrameBytes();
            }
        }
        return maxRequestFrameBytes.get();
    }

    private int effectiveDeclaredMaxRequestFrameBytes() {
        CompletableFuture<NativeExecutor> nextFuture = replacement.get();
        if (nextFuture != null && nextFuture.isDone() && !nextFuture.isCompletedExceptionally()) {
            NativeExecutor next = nextFuture.join();
            if (next != null) {
                return next.effectiveDeclaredMaxRequestFrameBytes();
            }
        }
        return declaredMaxRequestFrameBytes.get();
    }

    private int effectiveMaxRequestBodyBytes() {
        int declared = effectiveDeclaredMaxRequestFrameBytes();
        return declared > 0
                ? Math.max(0, declared - NativeProtocol.HEADER_BYTES)
                : MAX_REQUEST_BYTES;
    }

    static long encodedBytesAtMost(Object value) {
        long bytes = PIPELINE_VALUE_OVERHEAD_BYTES;
        if (value instanceof byte[] binary) {
            bytes += binary.length;
        } else if (value instanceof CharSequence text) {
            bytes += 3L * text.length();
        } else if (value instanceof List<?> values) {
            for (Object item : values) {
                bytes += encodedBytesAtMost(item);
            }
        } else if (value instanceof Object[] values) {
            for (Object item : values) {
                bytes += encodedBytesAtMost(item);
            }
        } else if (value instanceof Map<?, ?> entries) {
            for (Map.Entry<?, ?> entry : entries.entrySet()) {
                bytes += encodedBytesAtMost(entry.getKey()) + encodedBytesAtMost(entry.getValue());
            }
        }
        return bytes;
    }

    @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
    private PreparedPipelineBatch preparePipelineBatch(List<List<Object>> commands) {
        FlowCreatePipeline.Batch flowCreateBatch = FlowCreatePipeline.tryParse(commands);
        NativeFlowPipelineCodec.Encoded flowCreateMany =
                NativeFlowPipelineCodec.tryEncodeCreateMany(flowCreateBatch);
        if (flowCreateMany != null) {
            return preparedPipelineBatch(
                    NativeProtocol.OP_FLOW_CREATE_MANY,
                    laneFor(commands.get(0)),
                    flowCreateMany.payload(),
                    NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                    commands.size(),
                    PipelineResponseType.FLOW_MANY);
        }
        if (flowCreateBatch != null) {
            return preparedPipelineBatch(
                    NativeProtocol.OP_FLOW_CREATE_MANY,
                    laneFor(commands.get(0)),
                    encodeRequestBody(flowCreateBatch.typedPayload()),
                    0,
                    commands.size(),
                    PipelineResponseType.FLOW_MANY);
        }
        NativePipelineCodec.Encoded compact = NativePipelineCodec.tryEncodeDetailed(commands);
        if (compact != null) {
            return preparedPipelineBatch(
                    NativeProtocol.OP_PIPELINE,
                    laneFor(commands.get(0)),
                    compact.payload(),
                    NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                    commands.size(),
                    PipelineResponseType.PIPELINE);
        }

        List<Object> encodedCommands = new ArrayList<>(commands.size());
        long outerLane = 1;
        for (int index = 0; index < commands.size(); index++) {
            PreparedCommand prepared = prepareCommand(commands.get(index), false);
            if (index == 0) {
                outerLane = prepared.laneId();
            }
            Map<String, Object> encoded = new LinkedHashMap<>();
            encoded.put("opcode", prepared.opcode());
            encoded.put("lane_id", prepared.laneId());
            encoded.put("request_id", index + 1L);
            encoded.put("body", prepared.payload());
            encodedCommands.add(encoded);
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("atomicity", "none");
        payload.put("commands", encodedCommands);
        payload.put("return", "pairs");
        return preparedPipelineBatch(
                NativeProtocol.OP_PIPELINE,
                outerLane,
                encodeRequestBody(payload),
                0,
                commands.size(),
                PipelineResponseType.PIPELINE);
    }

    private PreparedPipelineBatch preparedPipelineBatch(
            int opcode,
            long laneId,
            byte[] body,
            int flags,
            int expected,
            PipelineResponseType responseType) {
        validateRequestBody(body);
        return new PreparedPipelineBatch(opcode, laneId, body, flags, expected, responseType);
    }

    private byte[] encodeRequestBody(Object payload) {
        int limit = effectiveMaxRequestBodyBytes();
        try {
            return NativeValueCodec.encode(payload, limit);
        } catch (NativeProtocolException error) {
            int declared = effectiveDeclaredMaxRequestFrameBytes();
            if (error.isFrameTooLarge() && declared > 0) {
                throw frameTooLarge(declared, error);
            }
            throw error;
        }
    }

    private CompletableFuture<List<Object>> executePipelineBatch(PreparedPipelineBatch batch) {
        Long deadlineNanos = deadlineAfter(requestTimeout);
        return AsyncFutures.map(
                requestWithRetryAsync(
                        batch.opcode(), batch.laneId(), batch.body(), batch.flags(), deadlineNanos),
                value -> mapPipelineResponse(value, batch, deadlineNanos));
    }

    private List<Object> mapPipelineResponse(
            Object value, PreparedPipelineBatch batch, Long deadlineNanos) {
        try {
            List<Object> results =
                    switch (batch.responseType()) {
                        case PIPELINE -> requirePipelineResults(value, batch.expected());
                        case FLOW_MANY -> requireFlowManyResults(value, batch.expected());
                    };
            if (deadlineExpired(deadlineNanos)) {
                throw requestTimeout();
            }
            return results;
        } catch (RuntimeException error) {
            if (deadlineExpired(deadlineNanos)) {
                throw requestTimeout(error);
            }
            throw error;
        }
    }

    private PreparedCommand prepareCommand(List<Object> args, boolean allowCustomPayload) {
        List<Object> command = validatedCommand(args);
        String name = commandName(command.get(0)).toUpperCase(Locale.ROOT);
        if (!dedicatedSession && DEDICATED_SESSION_COMMANDS.contains(name)) {
            throw new InvalidCommandException(
                    name + " requires transaction() or pubsubSession() on native TCP/TLS");
        }
        long laneId = laneFor(command);
        FlowManyCommandEncoder.Prepared flowMany =
                FlowManyCommandEncoder.tryPrepare(name, command.subList(1, command.size()));
        if (flowMany != null) {
            if (allowCustomPayload) {
                NativeFlowManyCodec.Encoded compact = NativeFlowManyCodec.tryEncode(flowMany);
                if (compact != null) {
                    return new PreparedCommand(
                            flowMany.opcode(),
                            laneId,
                            compact.payload(),
                            NativeProtocol.FLAG_CUSTOM_PAYLOAD);
                }
            }
            return new PreparedCommand(flowMany.opcode(), laneId, flowMany.payload(), 0);
        }
        FlowCommandEncoder.Prepared structured =
                FlowCommandEncoder.prepare(name, command.subList(1, command.size()));
        if (structured != null) {
            if (allowCustomPayload && structured.command() == FlowCommand.VALUE_MGET) {
                byte[] compactMget =
                        NativeCompactFlowRequestCodec.tryEncodeValueMget(structured.payload());
                if (compactMget != null) {
                    return new PreparedCommand(
                            structured.opcode(),
                            laneId,
                            compactMget,
                            NativeProtocol.FLAG_CUSTOM_PAYLOAD);
                }
            }
            return new PreparedCommand(structured.opcode(), laneId, structured.payload(), 0);
        }
        PreparedCommand directGet = tryPrepareDirectFlowGet(name, command, laneId);
        if (directGet != null) {
            return directGet;
        }

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("command", name);
        payload.put("args", new ArrayList<>(command.subList(1, command.size())));
        return new PreparedCommand(NativeProtocol.OP_COMMAND_EXEC, laneId, payload, 0);
    }

    private static PreparedCommand tryPrepareDirectFlowGet(
            String name, List<Object> command, long laneId) {
        if (!"FLOW.GET".equals(name)) {
            return null;
        }
        if (command.size() == 2) {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("id", command.get(1));
            return new PreparedCommand(NativeProtocol.OP_FLOW_GET, laneId, payload, 0);
        }
        if (command.size() == 4 && "PARTITION".equalsIgnoreCase(Resp.string(command.get(2)))) {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("id", command.get(1));
            payload.put("partition_key", command.get(3));
            return new PreparedCommand(NativeProtocol.OP_FLOW_GET, laneId, payload, 0);
        }
        return null;
    }

    private static List<Object> requirePipelineResults(Object value, int expected) {
        if (value instanceof NativeCompactResponseCodec.PipelineResults compact) {
            if (compact.values().size() != expected) {
                throw new NativeProtocolException(
                        "native PIPELINE returned an invalid number of results");
            }
            NativeCompactResponseCodec.PipelineFailure failure = compact.firstFailure();
            if (failure != null) {
                throw refused(failure.status(), failure.value());
            }
            return compact.values();
        }
        if (!(value instanceof List<?> results) || results.size() != expected) {
            throw new NativeProtocolException(
                    "native PIPELINE returned an invalid number of results");
        }
        List<Object> values = new ArrayList<>(expected);
        for (int index = 0; index < results.size(); index++) {
            Object item = results.get(index);
            if (!(item instanceof List<?> pair) || pair.size() != 2) {
                throw new NativeProtocolException(
                        "native PIPELINE returned an invalid result at index " + index);
            }
            String status = responseToken(pair.get(0));
            if (!"ok".equals(status)) {
                throw refused(status, pair.get(1));
            }
            values.add(pair.get(1));
        }
        return java.util.Collections.unmodifiableList(values);
    }

    private static List<Object> requireFlowManyResults(Object value, int expected) {
        if ("ok".equals(responseToken(value))) {
            return java.util.Collections.nCopies(expected, value);
        }
        if (!(value instanceof List<?> results) || results.size() != expected) {
            throw new NativeProtocolException(
                    "native FLOW.CREATE_MANY returned an invalid number of results");
        }
        for (Object item : results) {
            if (item instanceof List<?> pair && pair.size() == 2) {
                String status = responseToken(pair.get(0));
                if (!"ok".equals(status)) {
                    throw refused(status, pair.get(1));
                }
            }
        }
        return java.util.Collections.unmodifiableList(new ArrayList<>(results));
    }

    private static FerricStoreException refused(String status, Object value) {
        return FerricStoreErrors.map(new NativeServerException(pipelineStatus(status), value));
    }

    private static int pipelineStatus(String status) {
        return switch (status) {
            case "auth" -> NativeProtocol.STATUS_AUTH;
            case "noperm" -> NativeProtocol.STATUS_NOPERM;
            case "busy" -> NativeProtocol.STATUS_BUSY;
            case "reroute" -> NativeProtocol.STATUS_REROUTE;
            case "bad_request" -> NativeProtocol.STATUS_BAD_REQUEST;
            default -> NativeProtocol.STATUS_ERROR;
        };
    }

    private static String responseToken(Object value) {
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8).toLowerCase(Locale.ROOT);
        }
        return String.valueOf(value).toLowerCase(Locale.ROOT);
    }

    private CompletableFuture<Object> requestWithRetryAsync(
            int opcode, long laneId, byte[] body, int flags, Long deadlineNanos) {
        return requestWithRetryAsync(
                opcode, laneId, body, flags, deadlineNanos, NativeCompactClaimLayout.JOBS);
    }

    private CompletableFuture<Object> requestWithRetryAsync(
            int opcode,
            long laneId,
            byte[] body,
            int flags,
            Long deadlineNanos,
            NativeCompactClaimLayout claimLayout) {
        try {
            validateRequestBody(body);
        } catch (NativeProtocolException error) {
            return AsyncFutures.failed(error.asNotSent());
        } catch (RuntimeException error) {
            return AsyncFutures.failed(notSent("invalid native request body", error));
        }
        CompletableFuture<Object> result = new CompletableFuture<>();
        RetryOperation<Object> operation = new RetryOperation<>(result, claimLayout);
        operation
                .result()
                .whenComplete(
                        (ignored, failure) -> {
                            operation.cancelScheduled();
                            retryOperations.remove(operation);
                        });
        requestAttempt(opcode, laneId, body, flags, 0, deadlineNanos, operation);
        return result;
    }

    private void requestAttempt(
            int opcode,
            long laneId,
            byte[] body,
            int flags,
            int retries,
            Long deadlineNanos,
            RetryOperation<Object> operation) {
        CompletableFuture<Object> result = operation.result();
        if (result.isDone()) {
            return;
        }
        if (deadlineExpired(deadlineNanos)) {
            result.completeExceptionally(requestTimeoutBeforeSend());
            return;
        }
        CompletableFuture<NativeResponseCodec.Response> attempt =
                requestWithReconnectAsync(
                        opcode, laneId, body, flags, deadlineNanos, false, operation.claimLayout());
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        attempt.cancel(false);
                    }
                });
        attempt.whenComplete(
                (response, failure) -> {
                    if (failure != null) {
                        Throwable unwrapped = AsyncFutures.unwrap(failure);
                        RuntimeException error =
                                unwrapped instanceof RuntimeException runtime
                                        ? unwrapGoAway(runtime)
                                        : new NativeProtocolException(
                                                "native request failed", unwrapped);
                        result.completeExceptionally(error);
                        return;
                    }
                    completeAttempt(
                            opcode,
                            laneId,
                            body,
                            flags,
                            retries,
                            deadlineNanos,
                            operation,
                            response);
                });
    }

    private void completeAttempt(
            int opcode,
            long laneId,
            byte[] body,
            int flags,
            int retries,
            Long deadlineNanos,
            RetryOperation<Object> operation,
            NativeResponseCodec.Response response) {
        CompletableFuture<Object> result = operation.result();
        try {
            NativeServerException error = NativeResponseCodec.refusal(response);
            if (deadlineExpired(deadlineNanos)) {
                result.completeExceptionally(
                        error == null ? requestTimeout() : requestTimeout(error));
                return;
            }
            if (error == null) {
                result.complete(response.value());
                return;
            }
            if (!NativeRetryPolicy.shouldRetry(error, retries)) {
                result.completeExceptionally(FerricStoreErrors.map(error));
                return;
            }
            Long remaining = remainingNanos(deadlineNanos);
            if (remaining != null && remaining <= 0) {
                result.completeExceptionally(requestTimeout());
                return;
            }
            long retryDelayNanos =
                    remaining == null
                            ? TimeUnit.MILLISECONDS.toNanos(NativeRetryPolicy.retryAfterMs(error))
                            : boundedRetryDelayNanos(
                                    NativeRetryPolicy.retryAfterMs(error), remaining);
            scheduleOperation(
                    operation,
                    retryDelayNanos,
                    () ->
                            requestAttempt(
                                    opcode,
                                    laneId,
                                    body,
                                    flags,
                                    retries + 1,
                                    deadlineNanos,
                                    operation));
        } catch (RuntimeException error) {
            result.completeExceptionally(error);
        }
    }

    private void scheduleOperation(
            RetryOperation<?> operation, long retryDelayNanos, Runnable action) {
        CompletableFuture<?> result = operation.result();
        synchronized (retryOperations) {
            if (result.isDone()) {
                return;
            }
            RuntimeException termination = root.terminationFailure.get();
            if (isClosed() || termination != null) {
                operation.cancel(
                        termination == null
                                ? new NativeProtocolException(
                                        "native executor closed with requests in flight; outcome is unknown")
                                : termination);
                return;
            }
            retryOperations.add(operation);
            RetryTask task = operation.addTask(action);
            if (task == null) {
                retryOperations.remove(operation);
                return;
            }
            try {
                ScheduledFuture<?> scheduled =
                        retryExecutor.schedule(task, retryDelayNanos, TimeUnit.NANOSECONDS);
                task.attach(scheduled);
                if (result.isDone()) {
                    retryOperations.remove(operation);
                }
            } catch (RejectedExecutionException rejected) {
                retryOperations.remove(operation);
                RuntimeException currentTermination = root.terminationFailure.get();
                operation.cancel(currentTermination == null ? rejected : currentTermination);
            }
        }
    }

    List<ClaimedItem> claimJobsCompact(ClaimDueOptions options, long leaseMs, int limit) {
        return AsyncFutures.await(
                claimJobsCompactAsync(options, leaseMs, limit),
                error ->
                        new NativeProtocolException(
                                "native compact claim was interrupted after sending; outcome is unknown",
                                error));
    }

    CompletableFuture<List<ClaimedItem>> claimJobsCompactAsync(
            ClaimDueOptions options, long leaseMs, int limit) {
        byte[] body;
        NativeCompactClaimLayout layout;
        long laneId;
        Duration timeout = requestTimeout;
        try {
            body = NativeCompactFlowRequestCodec.encodeClaimDue(options, leaseMs, limit);
            layout =
                    NativeCompactClaimLayout.fromOptions(
                            options.includeState(), options.includeAttributes());
            laneId = laneForRoute(options.worker());
            if (options.blockMs() != null && options.blockMs() > 0) {
                laneId = waitingLane(laneId);
                long minMs = Math.addExact(options.blockMs(), 5_000L);
                if (minMs > timeout.toMillis()) {
                    timeout = Duration.ofMillis(minMs);
                }
            }
        } catch (RuntimeException failure) {
            return AsyncFutures.failed(notSent("failed to prepare compact claim", failure));
        }
        return AsyncFutures.map(
                requestWithRetryAsync(
                        NativeProtocol.OP_FLOW_CLAIM_DUE,
                        laneId,
                        body,
                        NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                        deadlineAfter(timeout),
                        layout),
                Resp::claimedItems);
    }

    boolean supportsCompleteAndClaim() {
        return negotiatedCapabilities()
                .supportsCompactCodec(
                        NativeProtocol.OP_FLOW_COMPLETE_AND_CLAIM, "flow_complete_and_claim_v1");
    }

    /** Refuses a claim that prefers partitions or states on a server that cannot. */
    void requireClaimPreference(ClaimDueOptions claim) {
        if (!claim.preferPartitions().isEmpty() && !negotiatedCapabilities().claimPreference()) {
            throw new ClaimPreferenceUnsupportedException(
                    "FerricStore server cannot prefer partitions; it needs ferricstore2 0.2.12 or"
                            + " newer");
        }
        if (!claim.preferStates().isEmpty() && !negotiatedCapabilities().claimStatePreference()) {
            throw new ClaimPreferenceUnsupportedException(
                    "FerricStore server cannot prefer states; requires ferricstore2 0.2.18 or"
                            + " newer");
        }
    }

    boolean supportsPreferenceOf(ClaimDueOptions claim) {
        return (claim.preferPartitions().isEmpty() || negotiatedCapabilities().claimPreference())
                && (claim.preferStates().isEmpty()
                        || negotiatedCapabilities().claimStatePreference());
    }

    void requireWorkerHeartbeat() {
        if (!negotiatedCapabilities().workerHeartbeat()) {
            throw new WorkerHeartbeatUnsupportedException(
                    "FerricStore server does not support worker heartbeats; requires ferricstore2"
                            + " 0.2.18 or newer");
        }
    }

    void requireFlowArchive() {
        if (!negotiatedCapabilities().flowArchive()) {
            throw new FlowArchiveUnsupportedException(
                    "FerricStore server does not support S3 Flow archive; requires ferricstore2"
                            + " 0.2.18 or newer");
        }
    }

    boolean supportsPushDelivery() {
        return negotiatedCapabilities()
                .supportsCompactCodec(NativeProtocol.OP_FLOW_PUSH_BATCH, "flow_push_batch_v1");
    }

    CompletableFuture<NativeCompactFlowCodec.DecodedCompleteAndClaim> completeAndClaimAsync(
            CompleteManyOptions complete,
            long effectiveNowMs,
            ClaimDueOptions claim,
            long leaseMs,
            int limit) {
        byte[] body;
        NativeCompactClaimLayout layout;
        long laneId;
        Duration timeout = requestTimeout;
        try {
            byte[] completeBody =
                    NativeCompactFlowRequestCodec.encodeCompleteManyCompact(
                            complete, effectiveNowMs);
            byte[] claimBody = NativeCompactFlowRequestCodec.encodeClaimDue(claim, leaseMs, limit);
            body = NativeCompactFlowRequestCodec.encodeCompleteAndClaim(completeBody, claimBody);
            layout =
                    NativeCompactClaimLayout.fromOptions(
                            claim.includeState(), claim.includeAttributes());
            laneId = laneForRoute(claim.worker());
            if (claim.blockMs() != null && claim.blockMs() > 0) {
                laneId = waitingLane(laneId);
                long minMs = Math.addExact(claim.blockMs(), 5_000L);
                if (minMs > timeout.toMillis()) {
                    timeout = Duration.ofMillis(minMs);
                }
            }
        } catch (RuntimeException failure) {
            return AsyncFutures.failed(
                    notSent("failed to prepare compact complete_and_claim", failure));
        }
        CompletableFuture<NativeResponseCodec.Response> responseFuture =
                requestWithReconnectAsync(
                        NativeProtocol.OP_FLOW_COMPLETE_AND_CLAIM,
                        laneId,
                        body,
                        NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                        deadlineAfter(timeout),
                        false,
                        layout);
        return AsyncFutures.map(
                responseFuture,
                response -> {
                    Object value = NativeResponseCodec.requireOk(response);
                    if (value instanceof NativeCompactFlowCodec.DecodedCompleteAndClaim decoded) {
                        return decoded;
                    }
                    throw new NativeProtocolException(
                            "unexpected non-compact reply for FLOW.COMPLETE_AND_CLAIM");
                });
    }

    FlowPushSubscription openPushSubscription(PushSubscriptionOptions options) {
        Objects.requireNonNull(options, "options");
        Long deadlineNanos = deadlineAfter(requestTimeout);
        NativeExecutor current = this;
        if (current.isClosed()) {
            throw NativeProtocolException.notSent("native connection is closed");
        }
        if (current.draining.get()) {
            current = current.awaitReplacementForPush(deadlineNanos);
        }
        int goAwayRetries = 0;
        while (true) {
            if (current.isClosed()) {
                throw NativeProtocolException.notSent("native connection is closed");
            }
            if (current.draining.get()) {
                if (current.dedicatedSession
                        || goAwayRetries >= MAX_GOAWAY_RETRIES
                        || current.deadlineExpired(deadlineNanos)) {
                    throw NativeProtocolException.notSent(GOAWAY_MESSAGE);
                }
                if (goAwayRetries > 0) {
                    current.sleepGoAwayBackoff(goAwayRetries, deadlineNanos);
                }
                goAwayRetries++;
                current = current.awaitReplacementForPush(deadlineNanos);
                continue;
            }
            if (!current.supportsPushDelivery()) {
                throw new FlowPushUnsupportedException(
                        "FerricStore server does not advertise flow_push_batch_v1");
            }
            try {
                return current.openPushSubscriptionOnce(options, deadlineNanos);
            } catch (RuntimeException failure) {
                if (isGoAwayFailure(failure)
                        && !current.dedicatedSession
                        && !current.isClosed()
                        && !current.deadlineExpired(deadlineNanos)
                        && goAwayRetries < MAX_GOAWAY_RETRIES) {
                    if (goAwayRetries > 0) {
                        current.sleepGoAwayBackoff(goAwayRetries, deadlineNanos);
                    }
                    goAwayRetries++;
                    current = current.awaitReplacementForPush(deadlineNanos);
                    continue;
                }
                throw unwrapGoAway(failure);
            }
        }
    }

    private FlowPushSubscription openPushSubscriptionOnce(
            PushSubscriptionOptions options, Long deadlineNanos) {
        ClaimDueOptions claim = options.claim();
        requireClaimPreference(claim);
        long leaseMs = claim.leaseMs() == 0 ? 30_000L : claim.leaseMs();
        byte[] claimBody =
                NativeCompactFlowRequestCodec.encodeClaimDue(claim, leaseMs, options.maxBatch());
        long subscriptionId = nextPushSubscriptionId();
        long laneId = laneForRoute(claim.worker());
        NativeCompactClaimLayout layout =
                NativeCompactClaimLayout.fromOptions(
                        claim.includeState(), claim.includeAttributes());
        FlowPushSubscription subscription =
                new FlowPushSubscription(
                        this,
                        subscriptionId,
                        laneId,
                        layout,
                        claim,
                        options.initialCredits(),
                        options.maxBatch());
        pushSubscriptions.put(subscriptionId, subscription);
        byte[] body =
                NativeCompactFlowRequestCodec.encodePushSubscribe(
                        subscriptionId, options.initialCredits(), options.maxBatch(), claimBody);
        try {
            NativeResponseCodec.Response response =
                    AsyncFutures.await(
                            requestEncodedAsync(
                                    NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE,
                                    laneId,
                                    body,
                                    NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                    deadlineNanos,
                                    false,
                                    layout,
                                    false),
                            error ->
                                    new NativeProtocolException(
                                            "native push subscribe was interrupted after sending",
                                            error));
            NativeResponseCodec.requireOk(response);
            return subscription;
        } catch (RuntimeException failure) {
            pushSubscriptions.remove(subscriptionId, subscription);
            subscription.end(unwrapGoAway(failure));
            throw failure;
        }
    }

    PushHandle subscribeReplacementPush(
            FlowPushSubscription subscription,
            ClaimDueOptions claim,
            int initialCredits,
            int maxBatch) {
        if (isClosed() || draining.get() || transportRetired.get()) {
            throw NativeProtocolException.notSent("native connection is closed");
        }
        requireClaimPreference(claim);
        long leaseMs = claim.leaseMs() == 0 ? 30_000L : claim.leaseMs();
        byte[] claimBody = NativeCompactFlowRequestCodec.encodeClaimDue(claim, leaseMs, maxBatch);
        long subscriptionId = nextPushSubscriptionId();
        long laneId = laneForRoute(claim.worker());
        NativeCompactClaimLayout layout =
                NativeCompactClaimLayout.fromOptions(
                        claim.includeState(), claim.includeAttributes());
        subscription.registerPendingSubscription(subscriptionId, laneId);
        pushSubscriptions.put(subscriptionId, subscription);
        byte[] body =
                NativeCompactFlowRequestCodec.encodePushSubscribe(
                        subscriptionId, initialCredits, maxBatch, claimBody);
        boolean subscribed = false;
        boolean unknownOutcome = false;
        try {
            NativeResponseCodec.Response response =
                    AsyncFutures.await(
                            requestEncodedAsync(
                                    NativeProtocol.OP_FLOW_PUSH_SUBSCRIBE,
                                    laneId,
                                    body,
                                    NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                    deadlineAfter(requestTimeout),
                                    false,
                                    layout,
                                    false),
                            error ->
                                    new NativeProtocolException(
                                            "native push resubscribe was interrupted after sending",
                                            error));
            NativeResponseCodec.requireOk(response);
            subscribed = true;
            return new PushHandle(subscriptionId, laneId);
        } catch (RuntimeException failure) {
            unknownOutcome = isUnknownOutcomeFailure(failure);
            throw failure;
        } finally {
            if (!subscribed) {
                pushSubscriptions.remove(subscriptionId, subscription);
                subscription.unregisterPendingSubscription(subscriptionId);
                if (unknownOutcome) {
                    sendPushUnsubscribeBestEffortAsync(subscriptionId, laneId);
                }
            }
        }
    }

    private boolean isUnknownOutcomeFailure(RuntimeException failure) {
        if (isTransportUnavailable()) {
            return false;
        }
        if (failure instanceof NativeServerException
                || failure.getCause() instanceof NativeServerException) {
            return false;
        }
        return failure instanceof RequestDeliveryFailure deliveryFailure
                && deliveryFailure.delivery() == RequestDelivery.UNKNOWN;
    }

    record PushHandle(long subscriptionId, long laneId) {}

    private NativeExecutor awaitReplacementForPush(Long deadlineNanos) {
        Long remaining = remainingNanos(deadlineNanos);
        if (remaining != null && remaining <= 0) {
            throw requestTimeoutBeforeSend();
        }
        CompletableFuture<NativeExecutor> waitForReplacement = replacementAsync().copy();
        if (remaining != null) {
            waitForReplacement.orTimeout(remaining, TimeUnit.NANOSECONDS);
        }
        try {
            return waitForReplacement.get();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            waitForReplacement.cancel(false);
            throw NativeProtocolException.notSent(
                    "interrupted waiting for replacement connection", error);
        } catch (ExecutionException error) {
            throw reconnectFailure(error);
        }
    }

    private static RuntimeException reconnectFailure(ExecutionException error) {
        Throwable cause = AsyncFutures.unwrap(error);
        if (cause instanceof TimeoutException) {
            return requestTimeoutBeforeSend(cause);
        }
        if (cause instanceof NativeProtocolException protocol) {
            return protocol.asNotSent();
        }
        return NativeProtocolException.notSent("failed to reconnect native connection", cause);
    }

    private void sleepGoAwayBackoff(int goAwayRetries, Long deadlineNanos) {
        long delayMs = GOAWAY_BACKOFF_BASE_MS << Math.min(goAwayRetries - 1, 4);
        Long remaining = remainingNanos(deadlineNanos);
        long delayNanos =
                remaining == null
                        ? TimeUnit.MILLISECONDS.toNanos(delayMs)
                        : boundedRetryDelayNanos(delayMs, remaining);
        if (delayNanos <= 0) {
            return;
        }
        try {
            TimeUnit.NANOSECONDS.sleep(delayNanos);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw NativeProtocolException.notSent(
                    "interrupted waiting for replacement connection", error);
        }
    }

    boolean isTransportUnavailable() {
        return isClosed() || draining.get() || transportRetired.get();
    }

    void sendPushCredit(long subscriptionId, long laneId, int grantCredits) {
        if (isTransportUnavailable()) {
            throw NativeProtocolException.notSent("native connection is closed");
        }
        byte[] body = NativeCompactFlowRequestCodec.encodePushCredit(subscriptionId, grantCredits);
        NativeResponseCodec.Response response =
                AsyncFutures.await(
                        requestEncodedAsync(
                                NativeProtocol.OP_FLOW_PUSH_CREDIT,
                                laneId,
                                body,
                                NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                                deadlineAfter(requestTimeout),
                                false,
                                NativeCompactClaimLayout.JOBS,
                                false),
                        error ->
                                new NativeProtocolException(
                                        "native push credit was interrupted after sending", error));
        NativeResponseCodec.requireOk(response);
    }

    void removePushSubscription(long subscriptionId, FlowPushSubscription subscription) {
        pushSubscriptions.remove(subscriptionId, subscription);
    }

    void sendPushUnsubscribeBestEffortAsync(long subscriptionId, long laneId) {
        if (isTransportUnavailable()) {
            return;
        }
        byte[] body = NativeCompactFlowRequestCodec.encodePushUnsubscribe(subscriptionId);
        requestEncodedAsync(
                        NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE,
                        laneId,
                        body,
                        NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                        deadlineAfter(Duration.ofSeconds(2)),
                        false,
                        NativeCompactClaimLayout.JOBS,
                        false)
                .exceptionally(ignored -> null);
    }

    void sendPushUnsubscribeBestEffort(long subscriptionId, long laneId) {
        if (isTransportUnavailable()) {
            return;
        }
        byte[] body = NativeCompactFlowRequestCodec.encodePushUnsubscribe(subscriptionId);
        try {
            CompletableFuture<NativeResponseCodec.Response> future =
                    requestEncodedAsync(
                            NativeProtocol.OP_FLOW_PUSH_UNSUBSCRIBE,
                            laneId,
                            body,
                            NativeProtocol.FLAG_CUSTOM_PAYLOAD,
                            deadlineAfter(Duration.ofSeconds(2)),
                            false,
                            NativeCompactClaimLayout.JOBS,
                            false);
            AsyncFutures.await(
                    future,
                    error ->
                            new NativeProtocolException(
                                    "native push unsubscribe interrupted", error));
        } catch (RuntimeException ignored) {
            // Best-effort cleanup on close: connection teardown already cancels server-side subs.
        }
    }

    private void handlePushBatch(NativeResponseAssembler.Assembled assembled) {
        if ((assembled.flags() & NativeProtocol.FLAG_CUSTOM_PAYLOAD) == 0) {
            failTransport(unsupportedCustomPayload(assembled));
            return;
        }
        long subscriptionId = NativeCompactFlowCodec.peekPushSubscriptionId(assembled.body());
        FlowPushSubscription subscription = pushSubscriptions.get(subscriptionId);
        if (subscription == null) {
            return;
        }
        NativeCompactFlowCodec.DecodedPushBatch batch =
                NativeCompactFlowCodec.decodePushBatch(assembled.body(), subscription.layout());
        if (batch.terminated() != null) {
            pushSubscriptions.remove(subscriptionId, subscription);
            Map<String, Object> errorMap = new LinkedHashMap<>();
            errorMap.put("code", "error");
            errorMap.put("message", batch.terminated().message());
            subscription.endForSubscriptionId(
                    subscriptionId,
                    FerricStoreErrors.map(
                            new NativeServerException(batch.terminated().status(), errorMap)));
            return;
        }
        subscription.deliver(subscriptionId, batch.jobs());
    }

    private void endPushSubscriptions(RuntimeException cause) {
        pushSubscriptions.forEach(
                (subscriptionId, subscription) -> {
                    if (pushSubscriptions.remove(subscriptionId, subscription)) {
                        subscription.end(cause);
                    }
                });
    }

    private long nextPushSubscriptionId() {
        return pushSubscriptionIds.updateAndGet(
                current -> current == Long.MAX_VALUE ? 1 : current + 1);
    }

    @Override
    public Object flowQuery(String query, Map<String, ?> params) {
        return AsyncFutures.await(
                flowQueryAsync(query, params),
                error ->
                        new NativeProtocolException(
                                "native Flow query was interrupted after sending; outcome is unknown",
                                error));
    }

    @Override
    public CompletableFuture<Object> flowQueryAsync(String query, Map<String, ?> params) {
        try {
            if (query == null || query.isBlank()) {
                throw new IllegalArgumentException("Flow query must not be blank");
            }
            Map<String, Object> typedParams = new LinkedHashMap<>();
            if (params != null) {
                params.forEach(
                        (name, value) -> {
                            if (name == null || name.isBlank()) {
                                throw new IllegalArgumentException(
                                        "Flow query parameter names must not be blank");
                            }
                            if (value == null) {
                                throw new IllegalArgumentException(
                                        "Flow query parameter '" + name + "' must not be null");
                            }
                            typedParams.put(name, value);
                        });
            }
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("version", "FQL1");
            payload.put("query", query);
            payload.put("params", typedParams);
            Object route = typedParams.getOrDefault("partition", query);
            long laneId = laneForRoute(route);
            byte[] body = encodeRequestBody(payload);
            validateRequestBody(body);
            return AsyncFutures.map(
                    requestWithReconnectAsync(
                            NativeProtocol.OP_FLOW_QUERY,
                            laneId,
                            body,
                            0,
                            deadlineAfter(requestTimeout),
                            false,
                            NativeCompactClaimLayout.JOBS),
                    NativeResponseCodec::requireOk);
        } catch (RuntimeException error) {
            return AsyncFutures.failed(notSent("failed to prepare native Flow query", error));
        }
    }

    private NativeResponseCodec.Response request(int opcode, long laneId, Object payload) {
        return AsyncFutures.await(
                requestAsync(opcode, laneId, payload),
                error ->
                        new NativeProtocolException(
                                "native request was interrupted after sending; outcome is unknown",
                                error));
    }

    private CompletableFuture<NativeResponseCodec.Response> requestAsync(
            int opcode, long laneId, Object payload) {
        byte[] body;
        try {
            body = NativeValueCodec.encode(payload, MAX_REQUEST_BYTES);
            validateUnauthenticatedSize(body.length);
        } catch (RuntimeException error) {
            return AsyncFutures.failed(notSent("failed to encode native request", error));
        }
        return AsyncFutures.map(
                requestEncodedAsync(
                        opcode,
                        laneId,
                        body,
                        0,
                        deadlineAfter(requestTimeout),
                        false,
                        NativeCompactClaimLayout.JOBS,
                        false),
                response -> response,
                error -> error instanceof RuntimeException runtime ? unwrapGoAway(runtime) : error);
    }

    private CompletableFuture<NativeResponseCodec.Response> requestWithReconnectAsync(
            int opcode,
            long laneId,
            byte[] body,
            int flags,
            Long deadlineNanos,
            boolean priorAttemptSent,
            NativeCompactClaimLayout claimLayout) {
        CompletableFuture<NativeResponseCodec.Response> result = new CompletableFuture<>();
        RetryOperation<NativeResponseCodec.Response> operation =
                new RetryOperation<>(result, claimLayout);
        operation
                .result()
                .whenComplete(
                        (ignored, failure) -> {
                            operation.cancelScheduled();
                            retryOperations.remove(operation);
                        });
        reconnectAttempt(
                opcode, laneId, body, flags, deadlineNanos, priorAttemptSent, 0, operation);
        return result;
    }

    private void reconnectAttempt(
            int opcode,
            long laneId,
            byte[] body,
            int flags,
            Long deadlineNanos,
            boolean priorAttemptSent,
            int goAwayRetries,
            RetryOperation<NativeResponseCodec.Response> operation) {
        CompletableFuture<NativeResponseCodec.Response> result = operation.result();
        if (result.isDone()) {
            return;
        }
        if (goAwayRetries > 0 && deadlineExpired(deadlineNanos)) {
            result.completeExceptionally(
                    priorAttemptSent ? requestTimeout() : requestTimeoutBeforeSend());
            return;
        }
        CompletableFuture<NativeResponseCodec.Response> attempt =
                requestEncodedAsync(
                        opcode,
                        laneId,
                        body,
                        flags,
                        deadlineNanos,
                        priorAttemptSent,
                        operation.claimLayout(),
                        true);
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        attempt.cancel(false);
                    }
                });
        attempt.whenComplete(
                (response, failure) -> {
                    if (failure == null) {
                        result.complete(response);
                        return;
                    }
                    Throwable unwrapped = AsyncFutures.unwrap(failure);
                    RuntimeException error =
                            unwrapped instanceof RuntimeException runtime
                                    ? runtime
                                    : new NativeProtocolException(
                                            "native request failed", unwrapped);
                    if (isGoAwayFailure(error)
                            && !dedicatedSession
                            && !isClosed()
                            && !deadlineExpired(deadlineNanos)
                            && goAwayRetries < MAX_GOAWAY_RETRIES) {
                        if (goAwayRetries == 0) {
                            reconnectAttempt(
                                    opcode,
                                    laneId,
                                    body,
                                    flags,
                                    deadlineNanos,
                                    priorAttemptSent,
                                    goAwayRetries + 1,
                                    operation);
                        } else {
                            long delayMs = GOAWAY_BACKOFF_BASE_MS << Math.min(goAwayRetries - 1, 4);
                            Long remaining = remainingNanos(deadlineNanos);
                            long delayNanos =
                                    remaining == null
                                            ? TimeUnit.MILLISECONDS.toNanos(delayMs)
                                            : boundedRetryDelayNanos(delayMs, remaining);
                            scheduleOperation(
                                    operation,
                                    delayNanos,
                                    () ->
                                            reconnectAttempt(
                                                    opcode,
                                                    laneId,
                                                    body,
                                                    flags,
                                                    deadlineNanos,
                                                    priorAttemptSent,
                                                    goAwayRetries + 1,
                                                    operation));
                        }
                        return;
                    }
                    result.completeExceptionally(unwrapGoAway(error));
                });
    }

    private CompletableFuture<NativeResponseCodec.Response> requestEncodedAsync(
            int opcode,
            long laneId,
            byte[] body,
            int flags,
            Long deadlineNanos,
            boolean priorAttemptSent,
            NativeCompactClaimLayout claimLayout,
            boolean allowReplacement) {
        if (isClosed()) {
            return AsyncFutures.failed(
                    NativeProtocolException.notSent("native connection is closed"));
        }
        if (draining.get()) {
            if (!allowReplacement || dedicatedSession) {
                return AsyncFutures.failed(goAwayFailure());
            }
            return requestOnReplacementAsync(
                    opcode, laneId, body, flags, deadlineNanos, priorAttemptSent, claimLayout);
        }
        try {
            validateRequestBody(body);
        } catch (RuntimeException error) {
            return AsyncFutures.failed(notSent("invalid native request body", error));
        }
        if (deadlineExpired(deadlineNanos)) {
            return AsyncFutures.failed(
                    priorAttemptSent ? requestTimeout() : requestTimeoutBeforeSend());
        }
        if (!pendingSlots.tryAcquire()) {
            return AsyncFutures.failed(
                    NativeProtocolException.notSent("native pending request limit exceeded"));
        }
        if (isClosed()) {
            pendingSlots.release();
            return AsyncFutures.failed(
                    NativeProtocolException.notSent("native connection is closed"));
        }
        long requestId;
        try {
            requestId = nextRequestId();
        } catch (RuntimeException error) {
            pendingSlots.release();
            return AsyncFutures.failed(notSent("failed to allocate native request id", error));
        }
        long lane = laneId < 0 ? waitingLanes.take(nanoTime.getAsLong(), -laneId) : laneId;
        NativeFrame.Identity identity = new NativeFrame.Identity(lane, opcode, requestId);
        CompletableFuture<NativeResponseCodec.Response> wireResponse = new CompletableFuture<>();
        CompletableFuture<NativeResponseCodec.Response> result = new CompletableFuture<>();
        PendingRequest request =
                new PendingRequest(
                        identity,
                        wireResponse,
                        deadlineNanos,
                        new AtomicBoolean(),
                        new AtomicBoolean(),
                        priorAttemptSent,
                        socket,
                        output,
                        claimLayout);
        pending.put(requestId, request);

        Long remaining = remainingNanos(deadlineNanos);
        if (remaining != null) {
            wireResponse.orTimeout(remaining, TimeUnit.NANOSECONDS);
        }
        wireResponse.whenComplete(
                (response, failure) -> {
                    if (laneId < 0) {
                        giveBackLane(lane, response != null, deadlineNanos);
                    }
                    removePending(requestId, request);
                    if (wireResponse.isCancelled()) {
                        abortIncompleteWrite(request);
                        return;
                    }
                    if (failure instanceof TimeoutException || deadlineExpired(deadlineNanos)) {
                        NativeProtocolException timeout = timeoutFailure(request, failure);
                        result.completeExceptionally(timeout);
                        abortIncompleteWrite(request);
                    } else if (failure != null) {
                        result.completeExceptionally(AsyncFutures.unwrap(failure));
                    } else {
                        result.complete(response);
                    }
                });
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        removePending(requestId, request);
                        wireResponse.cancel(false);
                    }
                });

        if (isClosed() && removePending(requestId, request)) {
            wireResponse.completeExceptionally(
                    NativeProtocolException.notSent("native connection is closed"));
            return result;
        }

        try {
            writeExecutor.execute(
                    () -> writeRequest(lane, opcode, requestId, flags, body, request));
        } catch (RejectedExecutionException error) {
            if (removePending(requestId, request)) {
                wireResponse.completeExceptionally(
                        isClosed()
                                ? NativeProtocolException.notSent(
                                        "native connection is closed", error)
                                : replacedBeforeSending(error));
            }
        }
        return result;
    }

    /** Marks a request that waits at the server, so it gets a lane of its own if one is free. */
    private static long waitingLane(long laneId) {
        return -laneId;
    }

    private void giveBackLane(long lane, boolean answered, Long deadlineNanos) {
        if (answered) {
            waitingLanes.giveBack(lane, nanoTime.getAsLong());
        } else if (deadlineNanos != null) {
            // The caller gave up, but the server may still wait for as long as it was asked to.
            waitingLanes.giveBack(lane, deadlineNanos);
        }
    }

    private CompletableFuture<NativeResponseCodec.Response> requestOnReplacementAsync(
            int opcode,
            long laneId,
            byte[] body,
            int flags,
            Long deadlineNanos,
            boolean priorAttemptSent,
            NativeCompactClaimLayout claimLayout) {
        CompletableFuture<NativeResponseCodec.Response> result = new CompletableFuture<>();
        Long remaining = remainingNanos(deadlineNanos);
        if (remaining != null && remaining <= 0) {
            result.completeExceptionally(
                    priorAttemptSent ? requestTimeout() : requestTimeoutBeforeSend());
            return result;
        }
        CompletableFuture<NativeExecutor> waitForReplacement = replacementAsync().copy();
        if (remaining != null) {
            waitForReplacement.orTimeout(remaining, TimeUnit.NANOSECONDS);
        }
        AtomicReference<CompletableFuture<NativeResponseCodec.Response>> delegated =
                new AtomicReference<>();
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        CompletableFuture<NativeResponseCodec.Response> current = delegated.get();
                        if (current != null) {
                            current.cancel(false);
                        }
                        waitForReplacement.cancel(false);
                    }
                });
        waitForReplacement.whenComplete(
                (next, failure) -> {
                    if (failure != null) {
                        Throwable error = AsyncFutures.unwrap(failure);
                        if (error instanceof TimeoutException) {
                            result.completeExceptionally(
                                    priorAttemptSent
                                            ? requestTimeout(error)
                                            : requestTimeoutBeforeSend(error));
                        } else if (priorAttemptSent) {
                            result.completeExceptionally(uncertainOutcome(error));
                        } else {
                            result.completeExceptionally(
                                    NativeProtocolException.notSent(
                                            "failed to reconnect native connection", error));
                        }
                        return;
                    }
                    if (isClosed()) {
                        result.completeExceptionally(
                                NativeProtocolException.notSent("native connection is closed"));
                        return;
                    }
                    CompletableFuture<NativeResponseCodec.Response> current =
                            next.requestEncodedAsync(
                                    opcode,
                                    laneId,
                                    body,
                                    flags,
                                    deadlineNanos,
                                    priorAttemptSent,
                                    claimLayout,
                                    false);
                    delegated.set(current);
                    if (result.isCancelled()) {
                        current.cancel(false);
                        return;
                    }
                    current.whenComplete(
                            (response, currentFailure) -> {
                                if (currentFailure != null) {
                                    result.completeExceptionally(
                                            AsyncFutures.unwrap(currentFailure));
                                } else {
                                    result.complete(response);
                                }
                            });
                });
        return result;
    }

    @SuppressWarnings({
        "PMD.CompareObjectsWithEquals", // the same executor, not an equal one
        "PMD.AvoidInstantiatingObjectsInLoops" // the loop goes round again only after a lost race
    })
    private CompletableFuture<NativeExecutor> replacementAsync() {
        if (root != this) {
            return root.replacementAsync();
        }
        while (true) {
            CompletableFuture<NativeExecutor> current = replacement.get();
            if (current != null && !isSpent(current)) {
                return current;
            }
            CompletableFuture<NativeExecutor> created = new CompletableFuture<>();
            if (replacement.compareAndSet(current, created)) {
                connectReplacement(created);
                return created;
            }
        }
    }

    /** Whether this replacement cannot take requests any more. */
    private static boolean isSpent(CompletableFuture<NativeExecutor> current) {
        if (!current.isDone()) {
            return false;
        }
        if (current.isCompletedExceptionally()) {
            return true;
        }
        NativeExecutor next = current.join();
        return next.draining.get() || next.closed.get();
    }

    private void connectReplacement(CompletableFuture<NativeExecutor> created) {
        try {
            reconnectExecutor.execute(
                    () -> {
                        NativeExecutor next = null;
                        try {
                            next =
                                    new NativeExecutor(
                                            endpoint,
                                            transportOptions,
                                            dedicatedSession,
                                            nanoTime,
                                            requestTimeout,
                                            null,
                                            this);
                            next.initialize();
                            replacements.add(next);
                            if (next.transportRetired.get()) {
                                replacements.remove(next);
                            }
                            if (closed.get()) {
                                throw NativeProtocolException.notSent("native executor is closed");
                            }
                            maxRequestFrameBytes.set(next.maxRequestFrameBytes.get());
                            declaredMaxRequestFrameBytes.set(
                                    next.declaredMaxRequestFrameBytes.get());
                            negotiatedCapabilities.set(next.negotiatedCapabilities.get());
                            ServerClockSample nextClock = next.observedServerClock.get();
                            if (nextClock != null) {
                                observedServerClock.set(nextClock);
                            }
                            if (!created.complete(next)) {
                                next.close();
                            }
                        } catch (IOException | RuntimeException error) {
                            if (next != null) {
                                next.close();
                            }
                            replacement.compareAndSet(created, null);
                            created.completeExceptionally(error);
                        }
                    });
        } catch (RejectedExecutionException error) {
            replacement.compareAndSet(created, null);
            created.completeExceptionally(error);
        }
    }

    private void writeRequest(
            long laneId,
            int opcode,
            long requestId,
            int flags,
            byte[] body,
            PendingRequest request) {
        try {
            synchronized (writeLock) {
                if (!markWriteStarted(request)) {
                    return;
                }
                NativeFrame.writeRequest(request.output(), laneId, opcode, requestId, flags, body);
                request.output().flush();
                synchronized (request) {
                    request.writeComplete().set(true);
                }
            }
        } catch (IOException error) {
            removePending(requestId, request);
            NativeProtocolException uncertain = uncertainOutcome(error);
            request.future().completeExceptionally(uncertain);
            failTransport(uncertain);
        }
    }

    private boolean markWriteStarted(PendingRequest request) {
        RuntimeException failure;
        synchronized (request) {
            if (request.future().isDone()) {
                return false;
            }
            if (isClosed()) {
                failure = NativeProtocolException.notSent("native connection is closed");
            } else if (draining.get()) {
                failure = goAwayFailure();
            } else if (deadlineExpired(request.deadlineNanos())) {
                failure = requestTimeoutBeforeSend();
            } else {
                request.sent().set(true);
                if (request.identity().opcode() != NativeProtocol.OP_HELLO
                        && request.identity().opcode() != NativeProtocol.OP_AUTH) {
                    dataWriteStarted.countDown();
                }
                return true;
            }
        }
        if (removePending(request.identity().requestId(), request)) {
            request.future().completeExceptionally(failure);
        }
        retireIfGoAwayDrained();
        return false;
    }

    /**
     * Closes the connection when a request its caller gave up on stays half written, since nothing
     * else can be sent after a part of a frame. Most such writes are complete a moment later, or
     * are already and only the note of it is missing, so they get {@link #ABANDONED_WRITE_GRACE}
     * first: the connection is shared, and closing it fails the requests of everybody else.
     */
    private void abortIncompleteWrite(PendingRequest request) {
        if (!writeIncomplete(request)) {
            return;
        }
        try {
            retryExecutor.schedule(
                    () -> {
                        if (writeIncomplete(request)) {
                            failInterruptedWrite();
                        }
                    },
                    ABANDONED_WRITE_GRACE.toMillis(),
                    TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException closing) {
            failInterruptedWrite();
        }
    }

    private static boolean writeIncomplete(PendingRequest request) {
        synchronized (request) {
            return request.sent().get() && !request.writeComplete().get();
        }
    }

    private void failInterruptedWrite() {
        failTransport(
                new NativeProtocolException(
                        "native request write was interrupted; connection was closed"));
    }

    private static RuntimeException notSent(String message, RuntimeException failure) {
        if (failure instanceof NativeProtocolException protocol) {
            return protocol.asNotSent();
        }
        if (failure instanceof RequestDeliveryFailure) {
            return failure;
        }
        return NativeProtocolException.notSent(message, failure);
    }

    private boolean removePending(long requestId, PendingRequest request) {
        if (pending.remove(requestId, request)) {
            pendingSlots.release();
            retireIfGoAwayDrained();
            return true;
        }
        return false;
    }

    private PendingRequest removePending(long requestId) {
        PendingRequest request = pending.remove(requestId);
        if (request != null) {
            pendingSlots.release();
            retireIfGoAwayDrained();
        }
        return request;
    }

    private void retireIfGoAwayDrained() {
        if (draining.get() && pending.isEmpty()) {
            closeTransport();
        }
    }

    /** Closes the socket for good; a replacement takes the next requests. */
    private void closeTransport() {
        if (!transportRetired.compareAndSet(false, true)) {
            return;
        }
        try {
            socket.close();
        } catch (IOException ignored) {
            // Nothing is written to it any more, and a failure that led here is the one to report.
        }
        writeExecutor.shutdownNow();
        root.replacements.remove(this);
    }

    /** Ends this connection and leaves what comes next to a replacement. */
    private void retire(RuntimeException failure) {
        draining.set(true);
        closeTransport();
        pending.forEach(
                (requestId, request) -> {
                    if (removePending(requestId, request)) {
                        request.future()
                                .completeExceptionally(
                                        mayHaveBeenSent(request)
                                                ? failure
                                                : replacedBeforeSending(failure));
                    }
                });
        endPushSubscriptions(
                new NativeProtocolException(
                        "flow push subscription ended: its connection closed", failure));
    }

    private static RuntimeException deliveryFailure(
            PendingRequest request, RuntimeException failure) {
        return mayHaveBeenSent(request)
                ? failure
                : NativeProtocolException.notSent(
                        "native connection failed before the request was sent", failure);
    }

    private static boolean mayHaveBeenSent(PendingRequest request) {
        synchronized (request) {
            return request.priorAttemptSent() || request.sent().get();
        }
    }

    /** The request may go to the replacement, as this connection never sent it. */
    private static RuntimeException replacedBeforeSending(RuntimeException failure) {
        return NativeProtocolException.notSent(
                "native connection failed before the request was sent", new GoAwaySignal(failure));
    }

    private static RuntimeException goAwayFailure() {
        return NativeProtocolException.notSent(GOAWAY_MESSAGE, new GoAwaySignal());
    }

    private static RuntimeException dedicatedGoAwayFailure() {
        return new NativeProtocolException(GOAWAY_MESSAGE);
    }

    private static RuntimeException unwrapGoAway(RuntimeException error) {
        if (!isGoAwayFailure(error)) {
            return error;
        }
        Throwable cause = error.getCause();
        Throwable realCause = cause instanceof GoAwaySignal ? cause.getCause() : cause;
        if (error instanceof NativeProtocolException protocol
                && protocol.delivery() == RequestDelivery.NOT_SENT) {
            return realCause == null
                    ? NativeProtocolException.notSent(protocol.getMessage())
                    : NativeProtocolException.notSent(protocol.getMessage(), realCause);
        }
        return realCause == null
                ? new NativeProtocolException(error.getMessage())
                : new NativeProtocolException(error.getMessage(), realCause);
    }

    private static boolean isGoAwayFailure(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof GoAwaySignal) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    @SuppressWarnings("PMD.CompareObjectsWithEquals") // identity of the owning root executor
    private boolean isRoot() {
        return root == this;
    }

    private boolean isClosed() {
        return closed.get() || root.closed.get();
    }

    private void validateRequestBody(byte[] body) {
        Objects.requireNonNull(body, "native request body");
        if (body.length > MAX_REQUEST_BYTES) {
            throw NativeProtocolException.frameTooLarge(
                    "native request exceeds the maximum request size");
        }
        int declared = effectiveDeclaredMaxRequestFrameBytes();
        if (declared > 0 && (long) NativeProtocol.HEADER_BYTES + body.length > declared) {
            throw frameTooLarge(declared);
        }
        validateUnauthenticatedSize(body.length);
    }

    private static NativeProtocolException frameTooLarge(int maxFrameBytes) {
        return NativeProtocolException.frameTooLarge(frameTooLargeMessage(maxFrameBytes));
    }

    private static NativeProtocolException frameTooLarge(int maxFrameBytes, Throwable cause) {
        return NativeProtocolException.frameTooLarge(frameTooLargeMessage(maxFrameBytes), cause);
    }

    private static String frameTooLargeMessage(int maxFrameBytes) {
        return "native request frame exceeds the server max_frame_bytes limit ("
                + maxFrameBytes
                + " bytes)";
    }

    @Override
    public void close() {
        terminate(
                new NativeProtocolException(
                        "native executor closed with requests in flight; outcome is unknown"));
    }

    @Override
    public Object pollEvent(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }
        try {
            Object event = events.poll(durationToNanos(timeout), TimeUnit.NANOSECONDS);
            if (event == CLOSED_EVENT) {
                RuntimeException failure = eventFailure.get();
                throw failure == null
                        ? new NativeProtocolException("native event connection is closed")
                        : failure;
            }
            return event;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new NativeProtocolException("native event wait was interrupted", error);
        }
    }

    private void initialize() {
        Map<String, Object> hello = new LinkedHashMap<>();
        hello.put("compression", "none");
        hello.put("client_name", "ferricstore-java");
        hello.put(
                "compact_response_codecs",
                List.of(
                        "kv_mget_v1",
                        "ok_list_v1",
                        "pipeline_v1",
                        "flow_claim_jobs_v1",
                        "flow_query_result_v1",
                        "flow_record_v1"));
        Object helloValue =
                NativeResponseCodec.requireOk(request(NativeProtocol.OP_HELLO, 0, hello));
        NegotiatedCapabilities capabilities = NativeHelloContract.parse(helloValue);
        int effectiveLimit =
                Math.min(
                        NativeProtocol.DEFAULT_MAX_RESPONSE_BYTES, capabilities.maxResponseBytes());
        assembler.reconfigure(effectiveLimit);
        maxFrameBytes.set(effectiveLimit);
        int declared = NativeHelloContract.declaredMaxFrameBytes(helloValue);
        declaredMaxRequestFrameBytes.set(declared == 0 ? 0 : Math.min(MAX_REQUEST_BYTES, declared));
        maxRequestFrameBytes.set(
                Math.min(MAX_REQUEST_BYTES, NativeHelloContract.maxFrameBytes(helloValue)));
        negotiatedCapabilities.set(capabilities);
        captureHelloServerClock(helloValue);

        if (capabilities.authRequired() && endpoint.password() == null) {
            throw new NativeProtocolException(
                    "FerricStore requires authentication; provide credentials in the ferric URI");
        }
        if (endpoint.password() != null) {
            Map<String, Object> auth =
                    Map.of("username", endpoint.username(), "password", endpoint.password());
            NativeResponseCodec.requireOk(request(NativeProtocol.OP_AUTH, 0, auth));
        }
        authenticated.set(!capabilities.authRequired() || endpoint.password() != null);
        initialized.set(true);
        if (closed.get()) {
            throw new NativeProtocolException(
                    "native connection failed while it was opened", terminationFailure.get());
        }
    }

    private void captureHelloServerClock(Object helloValue) {
        if (!(helloValue instanceof Map<?, ?> rawHello)) {
            return;
        }
        Object rawNow = rawHello.get("server_now_ms");
        if (rawNow instanceof Number number && number.longValue() > 0L) {
            observedServerClock.set(
                    new ServerClockSample(number.longValue(), nanoTime.getAsLong(), true));
        }
    }

    private void readLoop(InputStream connectionInput) {
        try {
            while (!closed.get() && !transportRetired.get()) {
                NativeFrame frame = NativeFrame.readResponse(connectionInput, maxFrameBytes::get);
                if (transportRetired.get()) {
                    return;
                }
                NativeResponseAssembler.Assembled assembled =
                        assembler.add(frame.identity(), frame.flags(), frame.body());
                if (assembled == null) {
                    continue;
                }
                if (assembled.identity().requestId() == 0) {
                    if (assembled.identity().opcode() == NativeProtocol.OP_FLOW_PUSH_BATCH) {
                        handlePushBatch(assembled);
                        continue;
                    }
                    Object event =
                            NativeResponseCodec.requireOk(
                                    NativeResponseCodec.decode(assembled.body()));
                    if (!events.offer(event)) {
                        NativeProtocolException overflow = eventBufferOverflow();
                        failTransport(overflow);
                        return;
                    }
                    if (assembled.identity().opcode() == NativeProtocol.OP_GOAWAY) {
                        handleGoAway();
                    }
                    continue;
                }
                PendingRequest request = removePending(assembled.identity().requestId());
                if (request == null) {
                    continue;
                }
                if (!request.identity().equals(assembled.identity())) {
                    NativeProtocolException mismatch = identityMismatch(request, assembled);
                    request.future().completeExceptionally(mismatch);
                    failTransport(mismatch);
                    return;
                }
                try {
                    NativeResponseCodec.Response response;
                    if ((assembled.flags() & NativeProtocol.FLAG_CUSTOM_PAYLOAD) != 0) {
                        String codec =
                                negotiatedCapabilities
                                        .get()
                                        .compactResponseCodecs()
                                        .get(assembled.identity().opcode());
                        if (codec == null) {
                            throw unsupportedCustomPayload(assembled);
                        }
                        response =
                                NativeCompactResponseCodec.decode(
                                        codec, assembled.body(), request.claimLayout());
                    } else {
                        response = NativeResponseCodec.decode(assembled.body());
                    }
                    if (deadlineExpired(request.deadlineNanos())) {
                        request.future().completeExceptionally(requestTimeout());
                    } else {
                        request.future().complete(response);
                    }
                } catch (RuntimeException error) {
                    RuntimeException failure =
                            deadlineExpired(request.deadlineNanos())
                                    ? requestTimeout(error)
                                    : error;
                    request.future().completeExceptionally(failure);
                    failTransport(failure);
                    return;
                }
            }
        } catch (IOException error) {
            if (!closed.get()) {
                failTransport(uncertainOutcome(error));
            }
        } catch (RuntimeException error) {
            if (!closed.get()) {
                failTransport(error);
            }
        }
    }

    private void handleGoAway() {
        if (draining.compareAndSet(false, true)) {
            endPushSubscriptions(
                    new NativeProtocolException(
                            "flow push subscription ended: connection is draining after GOAWAY"));
            synchronized (writeLock) {
                if (dedicatedSession) {
                    terminate(dedicatedGoAwayFailure());
                } else {
                    retireIfGoAwayDrained();
                }
            }
        }
    }

    /** A session ends with its connection; a client's shared connection is replaced. */
    private void failTransport(RuntimeException failure) {
        if (dedicatedSession || !initialized.get() || isClosed()) {
            terminate(failure);
        } else {
            retire(failure);
        }
    }

    private static NativeProtocolException eventBufferOverflow() {
        return new NativeProtocolException(
                "native event buffer exceeded " + MAX_BUFFERED_EVENTS + " events");
    }

    private void validateUnauthenticatedSize(int bodyBytes) {
        NegotiatedCapabilities capabilities = negotiatedCapabilities.get();
        if (capabilities != null
                && capabilities.authRequired()
                && !authenticated.get()
                && bodyBytes > NativeProtocol.UNAUTHENTICATED_MAX_FRAME_BYTES) {
            throw NativeProtocolException.notSent(
                    "authenticate before submitting requests larger than the unauthenticated 64 KiB limit");
        }
    }

    private void terminate(RuntimeException failure) {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        terminationFailure.set(failure);
        cancelSessionOpenings();
        try {
            socket.close();
        } catch (IOException ignored) {
            // The original protocol or transport failure remains authoritative.
        }
        writeExecutor.shutdownNow();
        if (isRoot()) {
            reconnectExecutor.shutdownNow();
            CompletableFuture<NativeExecutor> pendingReplacement = replacement.getAndSet(null);
            if (pendingReplacement != null) {
                pendingReplacement.completeExceptionally(
                        NativeProtocolException.notSent("native connection is closed"));
            }
            synchronized (retryOperations) {
                retryExecutor.shutdownNow();
                retryOperations.forEach(operation -> operation.cancel(failure));
                retryOperations.clear();
            }
        }
        root.replacements.remove(this);
        if (isRoot()) {
            replacements.forEach(NativeExecutor::close);
        }
        assembler.clear();
        pending.forEach(
                (requestId, request) -> {
                    if (removePending(requestId, request)) {
                        request.future().completeExceptionally(deliveryFailure(request, failure));
                    }
                });
        endPushSubscriptions(
                new NativeProtocolException(
                        "flow push subscription ended: its connection closed", failure));
        eventFailure.compareAndSet(null, failure);
        if (!events.offer(CLOSED_EVENT)) {
            events.clear();
            if (!events.offer(CLOSED_EVENT)) {
                eventFailure.compareAndSet(
                        null,
                        new NativeProtocolException(
                                "native event stream closed without a terminal marker"));
            }
        }
    }

    private static NativeProtocolException identityMismatch(
            PendingRequest request, NativeResponseAssembler.Assembled assembled) {
        return new NativeProtocolException(
                "native response identity mismatch: expected "
                        + request.identity()
                        + ", got "
                        + assembled.identity());
    }

    private static NativeProtocolException unsupportedCustomPayload(
            NativeResponseAssembler.Assembled assembled) {
        return new NativeProtocolException(
                "server sent an unnegotiated custom response payload for opcode 0x"
                        + Integer.toHexString(assembled.identity().opcode()));
    }

    private long nextRequestId() {
        return requestIds.updateAndGet(current -> current == Long.MAX_VALUE ? 1 : current + 1);
    }

    private static List<Object> validatedCommand(List<Object> args) {
        Objects.requireNonNull(args, "command args");
        if (args.isEmpty()) {
            throw new IllegalArgumentException("FerricStore command must not be empty");
        }
        for (int index = 0; index < args.size(); index++) {
            Object value = args.get(index);
            if (value == null) {
                throw new IllegalArgumentException(
                        "FerricStore command argument cannot be null at index " + index);
            }
        }
        commandName(args.get(0));
        return args;
    }

    private static String commandName(Object value) {
        if (value instanceof String text && !text.isBlank()) {
            return text;
        }
        if (value instanceof byte[] bytes) {
            try {
                String decoded =
                        StandardCharsets.UTF_8
                                .newDecoder()
                                .onMalformedInput(CodingErrorAction.REPORT)
                                .onUnmappableCharacter(CodingErrorAction.REPORT)
                                .decode(ByteBuffer.wrap(bytes))
                                .toString();
                if (!decoded.isBlank()) {
                    return decoded;
                }
            } catch (CharacterCodingException error) {
                throw new IllegalArgumentException("command name must be valid UTF-8", error);
            }
        }
        throw new IllegalArgumentException("command name must be a non-blank string");
    }

    private static long laneFor(List<Object> command) {
        Object route = NativeRouting.routeKey(command);
        return laneForRoute(route);
    }

    private static long laneForRoute(Object route) {
        int hash = route instanceof byte[] bytes ? Arrays.hashCode(bytes) : route.hashCode();
        return 1L + Math.floorMod(hash, DATA_LANES);
    }

    private static long durationToNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException ignored) {
            return Long.MAX_VALUE;
        }
    }

    private static Duration requirePositiveTimeout(Duration timeout) {
        Objects.requireNonNull(timeout, "request timeout");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("request timeout must be positive");
        }
        return timeout;
    }

    static long boundedRetryDelayNanos(long delayMs, long remainingNanos) {
        return Math.min(TimeUnit.MILLISECONDS.toNanos(delayMs), remainingNanos);
    }

    private Long deadlineAfter(Duration timeout) {
        if (timeout == null) {
            return null;
        }
        long timeoutNanos;
        try {
            timeoutNanos = timeout.toNanos();
        } catch (ArithmeticException ignored) {
            return null;
        }
        long now = nanoTime.getAsLong();
        return now + timeoutNanos;
    }

    private Long remainingNanos(Long deadlineNanos) {
        if (deadlineNanos == null) {
            return null;
        }
        long remaining = deadlineNanos - nanoTime.getAsLong();
        return remaining > 0 ? remaining : 0L;
    }

    private boolean deadlineExpired(Long deadlineNanos) {
        Long remaining = remainingNanos(deadlineNanos);
        return remaining != null && remaining <= 0;
    }

    private static NativeProtocolException requestTimeout() {
        return requestTimeout(new TimeoutException("native request deadline exceeded"));
    }

    private static NativeProtocolException requestTimeoutBeforeSend() {
        return requestTimeoutBeforeSend(
                new TimeoutException("native request deadline exceeded before sending"));
    }

    private static NativeProtocolException requestTimeoutBeforeSend(Throwable cause) {
        return NativeProtocolException.notSent("native request timed out before sending", cause);
    }

    private static NativeProtocolException requestTimeout(Throwable cause) {
        return new NativeProtocolException(
                "native request timed out after sending; outcome is unknown", cause);
    }

    private static NativeProtocolException timeoutFailure(PendingRequest request, Throwable cause) {
        synchronized (request) {
            return request.priorAttemptSent() || request.sent().get()
                    ? requestTimeout(cause)
                    : requestTimeoutBeforeSend(cause);
        }
    }

    private static NativeProtocolException uncertainOutcome(Throwable cause) {
        return new NativeProtocolException(
                "native connection failed after a request was sent; outcome is unknown", cause);
    }

    private static Thread writerThread(Runnable runnable) {
        Thread thread = new Thread(runnable, "ferricstore-native-writer");
        thread.setDaemon(true);
        return thread;
    }

    private static Thread reconnectThread(Runnable runnable) {
        Thread thread = new Thread(runnable, "ferricstore-native-reconnect");
        thread.setDaemon(true);
        return thread;
    }

    private static Thread retryThread(Runnable runnable) {
        Thread thread = new Thread(runnable, "ferricstore-native-retry");
        thread.setDaemon(true);
        return thread;
    }

    private static ScheduledThreadPoolExecutor retryExecutor() {
        ScheduledThreadPoolExecutor executor =
                new ScheduledThreadPoolExecutor(1, NativeExecutor::retryThread);
        executor.setRemoveOnCancelPolicy(true);
        // A replaced connection must leave no thread behind.
        executor.setKeepAliveTime(1, TimeUnit.SECONDS);
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    private enum PipelineResponseType {
        PIPELINE,
        FLOW_MANY
    }

    private sealed interface PipelineStep permits PreparedSingleStep, PreparedPipelineBatch {}

    private record PreparedSingleStep(
            int opcode, long laneId, byte[] body, int flags, Duration timeout)
            implements PipelineStep {}

    private record PreparedPipelineBatch(
            int opcode,
            long laneId,
            byte[] body,
            int flags,
            int expected,
            PipelineResponseType responseType)
            implements PipelineStep {}

    private record PreparedCommand(int opcode, long laneId, Object payload, int flags) {}

    private static Socket connectSocket(
            NativeEndpoint endpoint, SSLContext sslContext, SessionOpening opening)
            throws IOException {
        return connectSocket(
                endpoint,
                sslContext,
                opening,
                new NativeSocketFactory() {
                    @Override
                    public Socket openRaw() {
                        return new Socket();
                    }

                    @Override
                    public Socket createTls(Socket raw, NativeEndpoint target, SSLContext context)
                            throws IOException {
                        return context.getSocketFactory()
                                .createSocket(raw, target.host(), target.port(), true);
                    }
                });
    }

    static Socket connectSocketForTesting(
            NativeEndpoint endpoint, SSLContext sslContext, NativeSocketFactory factory)
            throws IOException {
        return connectSocket(
                endpoint, sslContext, null, Objects.requireNonNull(factory, "factory"));
    }

    private static Socket connectSocket(
            NativeEndpoint endpoint,
            SSLContext sslContext,
            SessionOpening opening,
            NativeSocketFactory factory)
            throws IOException {
        Socket raw = null;
        Socket layered = null;
        try {
            raw = factory.openRaw();
            if (opening != null) {
                opening.attachSocket(raw);
            }
            raw.setTcpNoDelay(true);
            raw.connect(
                    new InetSocketAddress(endpoint.host(), endpoint.port()),
                    Math.toIntExact(CONNECT_TIMEOUT.toMillis()));
            if (!endpoint.tls()) {
                return raw;
            }

            SSLContext context;
            try {
                context = sslContext == null ? SSLContext.getDefault() : sslContext;
            } catch (java.security.NoSuchAlgorithmException error) {
                throw new IOException("default TLS context is unavailable", error);
            }
            layered = factory.createTls(raw, endpoint, context);
            if (!(layered instanceof SSLSocket tls)) {
                throw new IOException("TLS socket factory did not create an SSLSocket");
            }
            if (opening != null) {
                opening.attachSocket(layered);
            }
            SSLParameters parameters = tls.getSSLParameters();
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            tls.setSSLParameters(parameters);
            tls.setSoTimeout(Math.toIntExact(REQUEST_TIMEOUT.toMillis()));
            tls.startHandshake();
            tls.setSoTimeout(0);
            return tls;
        } catch (IOException | RuntimeException error) {
            closeSocket(layered, raw, error);
            throw error;
        }
    }

    @SuppressWarnings("PMD.CompareObjectsWithEquals")
    private static void closeSocket(Socket layered, Socket raw, Throwable failure) {
        // Resource aliasing is based on object identity, not socket value equality.
        if (layered != null) {
            try {
                layered.close();
            } catch (IOException closeError) {
                if (closeError != failure) {
                    failure.addSuppressed(closeError);
                }
            }
        }
        if (raw != null && raw != layered) {
            try {
                raw.close();
            } catch (IOException closeError) {
                if (closeError != failure) {
                    failure.addSuppressed(closeError);
                }
            }
        }
    }

    interface NativeSocketFactory {
        Socket openRaw() throws IOException;

        Socket createTls(Socket raw, NativeEndpoint endpoint, SSLContext context)
                throws IOException;
    }

    private record PendingRequest(
            NativeFrame.Identity identity,
            CompletableFuture<NativeResponseCodec.Response> future,
            Long deadlineNanos,
            AtomicBoolean sent,
            AtomicBoolean writeComplete,
            boolean priorAttemptSent,
            Socket connection,
            OutputStream output,
            NativeCompactClaimLayout claimLayout) {}

    private static final class RetryOperation<T> {
        private final CompletableFuture<T> result;
        private final NativeCompactClaimLayout claimLayout;
        private final Set<RetryTask> scheduled = new HashSet<>();

        @SuppressWarnings("unused") // Used reflectively by NativeExecutorTest.
        private RetryOperation(CompletableFuture<T> result) {
            this(result, NativeCompactClaimLayout.JOBS);
        }

        private RetryOperation(CompletableFuture<T> result, NativeCompactClaimLayout claimLayout) {
            this.result = result;
            this.claimLayout = claimLayout;
        }

        private CompletableFuture<T> result() {
            return result;
        }

        private NativeCompactClaimLayout claimLayout() {
            return claimLayout;
        }

        private RetryTask addTask(Runnable action) {
            synchronized (this) {
                if (result.isDone()) {
                    return null;
                }
                RetryTask task = new RetryTask(this, action);
                scheduled.add(task);
                return task;
            }
        }

        private boolean start(RetryTask task) {
            synchronized (this) {
                return !result.isDone() && scheduled.remove(task);
            }
        }

        private void remove(RetryTask task) {
            synchronized (this) {
                scheduled.remove(task);
            }
        }

        private void cancelScheduled() {
            List<RetryTask> current;
            synchronized (this) {
                current = new ArrayList<>(scheduled);
                scheduled.clear();
            }
            current.forEach(RetryTask::cancel);
        }

        private void cancel(RuntimeException failure) {
            result.completeExceptionally(failure);
            cancelScheduled();
        }
    }

    private static final class RetryTask implements Runnable {
        private final RetryOperation<?> operation;
        private final Runnable action;
        private final AtomicReference<ScheduledFuture<?>> future = new AtomicReference<>();
        private final AtomicBoolean started = new AtomicBoolean();
        private final AtomicBoolean cancelled = new AtomicBoolean();

        private RetryTask(RetryOperation<?> operation, Runnable action) {
            this.operation = operation;
            this.action = action;
        }

        @Override
        public void run() {
            if (!started.compareAndSet(false, true) || !operation.start(this)) {
                return;
            }
            action.run();
        }

        private void attach(ScheduledFuture<?> current) {
            future.set(current);
            if (cancelled.get() || started.get() || operation.result().isDone()) {
                current.cancel(false);
                operation.remove(this);
            }
        }

        private void cancel() {
            cancelled.set(true);
            ScheduledFuture<?> current = future.get();
            if (current != null) {
                current.cancel(false);
            }
            operation.remove(this);
        }
    }

    // Cancellation may race with attachment; cleanup is eventual rather than a blocking barrier.
    private static final class SessionOpening {
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicReference<Socket> socket = new AtomicReference<>();
        private final AtomicReference<NativeExecutor> executor = new AtomicReference<>();

        private void attachSocket(Socket current) {
            socket.set(current);
            if (cancelled.get()) {
                closeSocket(current);
            }
        }

        private void attachExecutor(NativeExecutor current) {
            executor.set(current);
            if (cancelled.get()) {
                current.close();
            }
        }

        private boolean cancelled() {
            return cancelled.get();
        }

        private void cancel() {
            if (!cancelled.compareAndSet(false, true)) {
                return;
            }
            closeSocket(socket.get());
            NativeExecutor current = executor.get();
            if (current != null) {
                current.close();
            }
        }

        private static void closeSocket(Socket current) {
            if (current == null) {
                return;
            }
            try {
                current.close();
            } catch (IOException ignored) {
                // Session opening is already being cancelled.
            }
        }
    }

    /** Marks a request that this connection did not send and a replacement may. */
    private static final class GoAwaySignal extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private GoAwaySignal() {
            super();
        }

        private GoAwaySignal(Throwable cause) {
            super(cause);
        }
    }
}
