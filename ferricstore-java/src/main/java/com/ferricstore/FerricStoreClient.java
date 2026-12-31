package com.ferricstore;

import static com.ferricstore.CommandArgs.append;
import static com.ferricstore.CommandArgs.appendBool;
import static com.ferricstore.CommandArgs.appendEncoded;
import static com.ferricstore.CommandArgs.appendEntries;
import static com.ferricstore.CommandArgs.appendMutationFields;
import static com.ferricstore.CommandArgs.appendNamedValues;
import static com.ferricstore.CommandArgs.appendNames;
import static com.ferricstore.CommandArgs.appendPayloadRead;
import static com.ferricstore.CommandArgs.args;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * The connection to a FerricStore server, and the starting point for everything this SDK does.
 *
 * <p>Make one client when your program starts, share it between all threads, and close it at the
 * end. It is thread-safe, and commands from many threads travel over the same connection.
 *
 * <p>Where to go from here:
 *
 * <ul>
 *   <li>Run work in the background: {@link QueueClient} for one-step jobs, {@link WorkflowClient}
 *       for work with several steps
 *   <li>Handle Flows yourself: {@link #create(CreateOptions)}, {@link #claimJobs(ClaimDueOptions)},
 *       {@link #complete(CompleteOptions)}
 *   <li>Find Flows: {@link #get(String, String)}, {@link #flowQuery(String, Map)}, {@link
 *       #history(String, String, int)}
 *   <li>Start work at a time or again and again: {@link #flowSchedules()}
 *   <li>Store other data, on FerricStore (Elixir) only: {@link #kv()}, {@link #hash()}, {@link
 *       #lists()} and the other stores
 * </ul>
 *
 * <p>There are two servers. FerricStore (Elixir) has Flows and key-value commands. ferricstore2
 * (Rust) has only Flows, and answers any other command with an error.
 *
 * <p>Give a job to whoever is free, and look at it later:
 *
 * <pre>{@code
 * try (FerricStoreClient client =
 *         FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
 *     client.create(CreateOptions.builder("order-1001", "ship-order")
 *             .payload(Map.of("address", "12 Elm Street"))
 *             .build());
 *     FlowRecord order = client.get("order-1001", null);
 *     System.out.println(order.state());
 * }
 * }</pre>
 */
public final class FerricStoreClient implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_FLOW_QUERY_BYTES = 16 * 1024;
    // The names and values of one prefix in FERRICSTORE.HOTNESS: prefix, hot, cold, cold_pct.
    private static final int HOTNESS_ROW = 8;
    private final CommandExecutor executor;
    private final AutoCloseable closeable;
    private final Codec codec;
    private final String explicitUsername;
    private final AtomicBoolean loginPermanentlyNonRenewable = new AtomicBoolean();
    private final KeyValueStore kv;
    private final HashStore hash;
    private final ListStore lists;
    private final SetStore sets;
    private final SortedSetStore zset;
    private final StreamStore stream;
    private final BitmapStore bitmap;
    private final HyperLogLogStore hyperloglog;
    private final GeoStore geo;
    private final JsonStore json;
    private final BloomFilterStore bloom;
    private final CuckooFilterStore cuckoo;
    private final CountMinSketchStore cms;
    private final TopKStore topk;
    private final TDigestStore tdigest;
    private final FlowSteps flowSteps;
    private final DurableSteps durableSteps;
    private final FlowInsights flowInsights;
    private final FlowSchedules flowSchedules;
    private final FlowGovernance flowGovernance;
    private final FlowForks flowForks;
    private final Set<LeaseRenewal> leaseRenewals = ConcurrentHashMap.newKeySet();

    private FerricStoreClient(CommandExecutor executor, AutoCloseable closeable, Codec codec) {
        this(executor, closeable, codec, null);
    }

    private FerricStoreClient(
            CommandExecutor executor,
            AutoCloseable closeable,
            Codec codec,
            String explicitUsername) {
        this.executor = executor;
        this.closeable = closeable;
        this.codec = codec == null ? new RawCodec() : codec;
        this.explicitUsername = explicitUsername;
        this.kv = new KeyValueStore(this);
        this.hash = new HashStore(this);
        this.lists = new ListStore(this);
        this.sets = new SetStore(this);
        this.zset = new SortedSetStore(this);
        this.stream = new StreamStore(this);
        this.bitmap = new BitmapStore(this);
        this.hyperloglog = new HyperLogLogStore(this);
        this.geo = new GeoStore(this);
        this.json = new JsonStore(this);
        this.bloom = new BloomFilterStore(this);
        this.cuckoo = new CuckooFilterStore(this);
        this.cms = new CountMinSketchStore(this);
        this.topk = new TopKStore(this);
        this.tdigest = new TDigestStore(this);
        this.flowSteps = new FlowSteps(executor, this.codec);
        this.durableSteps = new DurableSteps(executor, this.codec);
        this.flowInsights = new FlowInsights(executor);
        this.flowSchedules = new FlowSchedules(executor, this.codec);
        this.flowGovernance = new FlowGovernance(executor);
        this.flowForks = new FlowForks(executor);
    }

    /**
     * Connects with the {@link RawCodec}: you get values back as {@code byte[]}, exactly as they
     * are stored.
     *
     * <p>For objects, use {@link #connect(String, Codec)} with a {@link JsonCodec}.
     *
     * <pre>{@code
     * try (FerricStoreClient bytes = FerricStoreClient.connect("ferric://127.0.0.1:6388")) {
     *     bytes.ping();
     * }
     * }</pre>
     *
     * @param ferricUri the address of the server; see {@link #connect(String, Codec)}
     * @return the client; close it when your program ends
     * @throws IllegalArgumentException if the address is not valid
     * @throws NativeProtocolException if the server cannot be reached
     */
    public static FerricStoreClient connect(String ferricUri) {
        return connect(ferricUri, new RawCodec());
    }

    /**
     * Connects to a server and chooses how your values are stored.
     *
     * <p>The start of the address decides how the client talks to the server:
     *
     * <ul>
     *   <li>{@code ferric://[user:password@]host[:port]}: the native protocol. The fastest, and the
     *       only one with transactions, Pub/Sub and push subscriptions. The default port is 6388.
     *   <li>{@code ferrics://}: the same over TLS.
     *   <li>{@code http://} and {@code https://}: ordinary web requests. Credentials go into {@link
     *       HttpTransportOptions}, never into the address.
     * </ul>
     *
     * When the connection is lost, for example because the server restarted, the commands that were
     * on their way fail with a {@link NativeProtocolException}. The next one connects again.
     *
     * <pre>{@code
     * try (FerricStoreClient orders = FerricStoreClient.connect(
     *         "ferric://127.0.0.1:6388", new JsonCodec())) {
     *     orders.create(CreateOptions.builder("order-1001", "ship-order")
     *             .payload(Map.of("address", "12 Elm Street"))
     *             .build());
     * }
     * }</pre>
     *
     * @param ferricUri the address of the server
     * @param codec how your objects become bytes and back; {@code null} means {@link RawCodec}.
     *     Every program that reads the same Flows needs the same one
     * @return the client; close it when your program ends
     * @throws IllegalArgumentException if the address is not valid
     * @throws NativeProtocolException if the server cannot be reached
     */
    public static FerricStoreClient connect(String ferricUri, Codec codec) {
        String scheme = endpointScheme(ferricUri);
        if ("http".equals(scheme) || "https".equals(scheme)) {
            return connect(ferricUri, codec, HttpTransportOptions.defaults());
        }
        if ("ferric".equals(scheme) || "ferrics".equals(scheme)) {
            return connect(ferricUri, codec, NativeTransportOptions.defaults());
        }
        throw unsupportedScheme();
    }

    /**
     * Connects over HTTP or HTTPS with your own settings: sign-in, timeouts, limits, TLS.
     *
     * <pre>{@code
     * HttpTransportOptions options = HttpTransportOptions.builder()
     *         .username("orders-worker")
     *         .password(System.getenv("FERRICSTORE_PASSWORD"))
     *         .build();
     * try (FerricStoreClient orders =
     *         FerricStoreClient.connect("https://flows.example.com", new JsonCodec(), options)) {
     *     orders.ping();
     * }
     * }</pre>
     *
     * @param endpoint an {@code http://} or {@code https://} address without credentials in it
     * @param codec how your objects become bytes and back; {@code null} means {@link RawCodec}
     * @param httpOptions the settings of the connection
     * @return the client; close it when your program ends
     * @throws IllegalArgumentException if the address does not start with {@code http://} or {@code
     *     https://}
     */
    public static FerricStoreClient connect(
            String endpoint, Codec codec, HttpTransportOptions httpOptions) {
        String scheme = endpointScheme(endpoint);
        if ("http".equals(scheme) || "https".equals(scheme)) {
            HttpExecutor executor = HttpExecutor.connect(endpoint, httpOptions);
            return new FerricStoreClient(executor, executor, codec);
        }
        if ("ferric".equals(scheme) || "ferrics".equals(scheme)) {
            throw new IllegalArgumentException(
                    "HttpTransportOptions can only be used with http:// or https:// URLs");
        }
        throw unsupportedScheme();
    }

    /**
     * Connects with the native protocol and your own settings: certificates and how many commands
     * may wait for an answer.
     *
     * <p>A server whose certificate comes from your own certificate authority:
     *
     * <pre>{@code
     * NativeTransportOptions options =
     *         NativeTransportOptions.builder().sslContext(SSLContext.getDefault()).build();
     * try (FerricStoreClient orders = FerricStoreClient.connect(
     *         "ferrics://flows.example.com:6388", new JsonCodec(), options)) {
     *     orders.ping();
     * }
     * }</pre>
     *
     * @param endpoint a {@code ferric://} or {@code ferrics://} address
     * @param codec how your objects become bytes and back; {@code null} means {@link RawCodec}
     * @param nativeOptions the settings of the connection
     * @return the client; close it when your program ends
     * @throws IllegalArgumentException if the address does not start with {@code ferric://} or
     *     {@code ferrics://}, or if the settings are {@code null}
     * @throws NativeProtocolException if the server cannot be reached
     */
    public static FerricStoreClient connect(
            String endpoint, Codec codec, NativeTransportOptions nativeOptions) {
        if (nativeOptions == null) {
            throw new IllegalArgumentException("native transport options cannot be null");
        }
        String scheme = endpointScheme(endpoint);
        if ("ferric".equals(scheme) || "ferrics".equals(scheme)) {
            NativeExecutor executor = NativeExecutor.connectWithOptions(endpoint, nativeOptions);
            return new FerricStoreClient(executor, executor, codec);
        }
        if ("http".equals(scheme) || "https".equals(scheme)) {
            throw new IllegalArgumentException(
                    "NativeTransportOptions can only be used with ferric:// or ferrics:// URLs");
        }
        throw unsupportedScheme();
    }

    /**
     * Makes a client on top of your own {@link CommandExecutor}, with the {@link RawCodec}. Use it
     * in tests, where the executor answers without a server.
     *
     * <p>Test code that reads an order, with an answer you choose:
     *
     * <pre>{@code
     * CommandExecutor pretend = args -> List.of("id", "order-1001", "state", "completed");
     * FerricStoreClient fake = FerricStoreClient.fromExecutor(pretend);
     * String state = fake.get("order-1001", null).state();
     * }</pre>
     *
     * @param executor receives every command and returns the answer
     * @return the client. Closing it does not close the executor, because you made that yourself
     */
    public static FerricStoreClient fromExecutor(CommandExecutor executor) {
        return fromExecutor(executor, new RawCodec());
    }

    /**
     * Makes a client on top of your own {@link CommandExecutor}, for tests or to put logging and
     * metrics around every command.
     *
     * <pre>{@code
     * CommandExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
     * CommandExecutor logged = args -> {
     *     System.out.println("sending " + args.get(0));
     *     return connection.execute(args);
     * };
     * FerricStoreClient orders = FerricStoreClient.fromExecutor(logged, new JsonCodec());
     * }</pre>
     *
     * @param executor receives every command and returns the answer
     * @param codec how your objects become bytes and back; {@code null} means {@link RawCodec}
     * @return the client. Closing it does not close the executor, because you made that yourself
     */
    public static FerricStoreClient fromExecutor(CommandExecutor executor, Codec codec) {
        return new FerricStoreClient(executor, null, codec);
    }

    static FerricStoreClient fromExecutorForTesting(
            CommandExecutor executor, Codec codec, String username) {
        return new FerricStoreClient(executor, null, codec, username);
    }

    String configuredUsername() {
        if (explicitUsername != null) {
            return explicitUsername;
        }
        if (executor instanceof NativeExecutor nativeExecutor) {
            return nativeExecutor.username();
        }
        if (executor instanceof HttpExecutor httpExecutor) {
            return httpExecutor.username();
        }
        return null;
    }

    boolean isLoginPermanentlyNonRenewable() {
        return loginPermanentlyNonRenewable.get();
    }

    void markLoginPermanentlyNonRenewable() {
        loginPermanentlyNonRenewable.set(true);
    }

    ServerClockSample observedServerClock() {
        if (executor instanceof NativeExecutor nativeExecutor) {
            return nativeExecutor.observedServerClock();
        }
        if (executor instanceof HttpExecutor httpExecutor) {
            return httpExecutor.observedServerClock();
        }
        return null;
    }

    /**
     * The codec of this client. Use it to decode the answers of methods that return plain {@code
     * byte[]}.
     *
     * <pre>{@code
     * Object answer = client.command("GET", "cart:42");
     * Object cart = answer == null ? null : client.codec().decode((byte[]) answer);
     * }</pre>
     *
     * @return the codec given to {@code connect}
     */
    public Codec codec() {
        return codec;
    }

    /**
     * The HTTP version of the newest answer, to check that HTTP/2 works through your gateway.
     *
     * <pre>{@code
     * System.out.println("this client speaks " + client.observedHttpVersion());
     * }</pre>
     *
     * @return the version; {@code null} before the first answer, and always for a {@code ferric://}
     *     client
     */
    public java.net.http.HttpClient.Version observedHttpVersion() {
        return executor instanceof HttpExecutor http ? http.observedVersion() : null;
    }

    CommandExecutor commandExecutor() {
        return executor;
    }

    /**
     * Sends any command and returns the answer as it comes. Use it for commands that have no method
     * here yet.
     *
     * <p>The codec is not used: arguments go out as they are, and text comes back as {@code
     * byte[]}.
     *
     * <pre>{@code
     * long keys = (Long) client.command("DBSIZE");
     * }</pre>
     *
     * @param args the command name and its arguments: text, numbers or {@code byte[]}
     * @return the answer: {@code byte[]}, a number, a list, a map or {@code null}
     * @throws FerricStoreException if the server refuses the command
     */
    public Object command(Object... args) {
        return command(args(args));
    }

    /**
     * Sends any command, given as a list, and returns the answer as it comes. Handy when the number
     * of arguments is only known while the program runs.
     *
     * <pre>{@code
     * List<Object> command = new ArrayList<>(List.of("DEL"));
     * command.addAll(List.of("cart:41", "cart:42"));
     * Object removed = client.command(command);
     * }</pre>
     *
     * @param args the command name and its arguments: text, numbers or {@code byte[]}
     * @return the answer: {@code byte[]}, a number, a list, a map or {@code null}
     * @throws FerricStoreException if the server refuses the command
     */
    public Object command(List<Object> args) {
        return executor.execute(copyArgs(args));
    }

    /**
     * Sends any command and goes on without waiting for the answer.
     *
     * <pre>{@code
     * client.commandAsync("PING").thenAccept(pong -> System.out.println("the server is up"));
     * }</pre>
     *
     * @param args the command name and its arguments: text, numbers or {@code byte[]}
     * @return a future with the answer as it comes; it fails with a {@link FerricStoreException}
     *     when the server refuses the command
     */
    public CompletableFuture<Object> commandAsync(Object... args) {
        return commandAsync(args(args));
    }

    /**
     * Sends any command, given as a list, and goes on without waiting for the answer.
     *
     * <pre>{@code
     * List<Object> command = List.of("DEL", "cart:41", "cart:42");
     * client.commandAsync(command).thenAccept(removed -> System.out.println(removed));
     * }</pre>
     *
     * @param args the command name and its arguments: text, numbers or {@code byte[]}
     * @return a future with the answer as it comes; it fails with a {@link FerricStoreException}
     *     when the server refuses the command
     */
    public CompletableFuture<Object> commandAsync(List<Object> args) {
        return executor.executeAsync(copyArgs(args));
    }

    /**
     * Sends a Flow command by its constant, so a typing mistake in the name cannot happen. Use it
     * for an option that the typed methods do not offer yet.
     *
     * <pre>{@code
     * Object counts = client.command(FlowCommand.INFO, "ship-order");
     * }</pre>
     *
     * @param command the Flow command
     * @param args its arguments, in the order of the server's command reference
     * @return the answer as it comes, not decoded
     * @throws FerricStoreException if the server refuses the command
     */
    public Object command(FlowCommand command, Object... args) {
        List<Object> values = new ArrayList<>(args.length + 1);
        values.add(command.wireName());
        values.addAll(List.of(args));
        return executor.execute(values);
    }

    /**
     * Sends a Flow command by its constant and goes on without waiting for the answer.
     *
     * <pre>{@code
     * client.commandAsync(FlowCommand.INFO, "ship-order")
     *         .thenAccept(counts -> System.out.println("the queue was counted"));
     * }</pre>
     *
     * @param command the Flow command
     * @param args its arguments, in the order of the server's command reference
     * @return a future with the answer as it comes, not decoded
     */
    public CompletableFuture<Object> commandAsync(FlowCommand command, Object... args) {
        List<Object> values = new ArrayList<>(args.length + 1);
        values.add(command.wireName());
        values.addAll(List.of(args));
        return executor.executeAsync(values);
    }

    /**
     * Sends many commands in one go and returns all answers, which saves a round trip for each.
     *
     * <p>The commands are independent: one that is refused does not undo or stop the others. For
     * all or nothing use {@link #transaction()}. Many Flows are made faster with {@link
     * #createMany(CreateManyOptions)}.
     *
     * <pre>{@code
     * List<Object> values = client.pipeline(List.of(
     *         List.of("GET", "stock:pen"),
     *         List.of("GET", "stock:ink")));
     * }</pre>
     *
     * @param commands the commands, each a name with its arguments
     * @return one undecoded answer for each command, in the order of the commands
     * @throws FerricStoreException if a command was refused: the first refusal, although the others
     *     may have been carried out
     */
    public List<Object> pipeline(List<List<Object>> commands) {
        return executor.pipeline(commands.stream().map(FerricStoreClient::copyArgs).toList());
    }

    /**
     * Sends many commands in one go and goes on without waiting for the answers. The commands are
     * independent of each other.
     *
     * <pre>{@code
     * client.pipelineAsync(List.of(
     *         List.of("SET", "stock:pen", "12"),
     *         List.of("SET", "stock:ink", "3")))
     *         .thenRun(() -> System.out.println("the stock is saved"));
     * }</pre>
     *
     * @param commands the commands, each a name with its arguments
     * @return a future with one undecoded answer for each command, in order; it fails when a
     *     command was refused, although the others may have been carried out
     */
    public CompletableFuture<List<Object>> pipelineAsync(List<List<Object>> commands) {
        return executor.pipelineAsync(commands.stream().map(FerricStoreClient::copyArgs).toList());
    }

    /**
     * Finds Flows by what they are: their type, state, times and attributes. The language is called
     * FQL1; it looks like SQL but starts with {@code FROM} and has its own rules.
     *
     * <p>A query needs exactly one {@code partition_key =}, or a {@code run_id =}. A page also
     * needs {@code ORDER BY} with a direction and a {@code LIMIT} of 1 to 100. Give what comes from
     * a user as a parameter, so it can never change the query.
     *
     * <p>FerricStore finds a change up to a second later, and ferricstore2 at once. This holds for
     * all methods that list or count. {@link #get(String, String)} always shows the newest state.
     *
     * <p>The latest failed orders of a customer:
     *
     * <pre>{@code
     * Map<String, Object> page = client.flowQuery(
     *         "FROM runs WHERE partition_key = @customer AND type = 'ship-order' AND state = 'failed' "
     *                 + "ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS (run_id, attempts)",
     *         Map.of("customer", "customer-7"));
     * for (Object record : (List<?>) page.get("records")) {
     *     Map<?, ?> order = (Map<?, ?>) record;
     *     System.out.println(new String((byte[]) order.get("id"), StandardCharsets.UTF_8)
     *             + " after " + order.get("attempts") + " tries");
     * }
     * }</pre>
     *
     * @param query the query, up to 16,384 bytes
     * @param params the values of the {@code @names} in the query, without the {@code @}; {@code
     *     null} for none
     * @return the answer: {@code records} and {@code page} (with {@code has_more} and a {@code
     *     cursor}) for a page, {@code result} for a count. Text in the answer is undecoded {@code
     *     byte[]}.
     * @throws FlowQueryException if the query is wrong; it says what is wrong, where, and what to
     *     write instead
     * @throws IllegalArgumentException if the query is blank or too long, or a parameter has no
     *     name or no value
     */
    public Map<String, Object> flowQuery(String query, Map<String, ?> params) {
        validateFlowQuery(query);
        Map<String, Object> normalizedParams = normalizeFlowQueryParams(params);
        try {
            return Resp.map(executor.flowQuery(query, normalizedParams));
        } catch (RuntimeException error) {
            throw FlowQueryException.translate(error);
        }
    }

    /**
     * Runs a query without waiting for the answer. See {@link #flowQuery(String, Map)} for the
     * language.
     *
     * <p>How many orders are open?
     *
     * <pre>{@code
     * client.flowQueryAsync(
     *                 "FROM runs WHERE partition_key = @customer AND state IN ('paid', 'packed') RETURN COUNT",
     *                 Map.of("customer", "customer-7"))
     *         .thenAccept(answer ->
     *                 System.out.println(((Map<?, ?>) answer.get("result")).get("value") + " open"));
     * }</pre>
     *
     * @param query the query, up to 16,384 bytes
     * @param params the values of the {@code @names} in the query, without the {@code @}; {@code
     *     null} for none
     * @return a future with the answer. It fails with a {@link FlowQueryException} when the server
     *     refuses the query
     * @throws IllegalArgumentException if the query is blank or too long, or a parameter has no
     *     name or no value
     */
    public CompletableFuture<Map<String, Object>> flowQueryAsync(
            String query, Map<String, ?> params) {
        validateFlowQuery(query);
        Map<String, Object> normalizedParams = normalizeFlowQueryParams(params);
        CompletableFuture<Object> future;
        try {
            future = executor.flowQueryAsync(query, normalizedParams);
        } catch (RuntimeException error) {
            return AsyncFutures.failed(FlowQueryException.translate(error));
        }
        return AsyncFutures.map(future, Resp::map, FlowQueryException::translateThrowable);
    }

    /**
     * Single values under a key: caches, sessions, counters. Needs the FerricStore (Elixir) server;
     * ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.kv().set("cart:42", Map.of("items", 3));
     * }</pre>
     *
     * @return the key-value commands of this client
     */
    public KeyValueStore kv() {
        return kv;
    }

    /**
     * Objects with named fields that you read and change one by one, such as a customer's profile.
     * Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.hash().hset("customer:7", Map.of("name", "Ada", "city", "Rome"));
     * }</pre>
     *
     * @return the hash commands of this client
     */
    public HashStore hash() {
        return hash;
    }

    /**
     * Ordered lists that you add to and take from at both ends, such as the last ten pages a
     * visitor saw. Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.lists().rpush("visited:42", "/pens");
     * }</pre>
     *
     * @return the list commands of this client
     */
    public ListStore lists() {
        return lists;
    }

    /**
     * Collections without duplicates and without order, such as the tags of an article. Needs the
     * FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.sets().sadd("tags:pen", "office", "blue");
     * }</pre>
     *
     * @return the set commands of this client
     */
    public SetStore sets() {
        return sets;
    }

    /**
     * Members kept in the order of a number, such as a high-score list. Needs the FerricStore
     * (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.zset().zadd("highscore", List.of(new ZAddMember(4200, "ada")));
     * }</pre>
     *
     * @return the sorted-set commands of this client
     */
    public SortedSetStore zset() {
        return zset;
    }

    /**
     * Logs of events that several programs read at their own speed. Needs the FerricStore (Elixir)
     * server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.stream().xadd("events:orders", "*", Map.of("order_id", "order-1001"));
     * }</pre>
     *
     * @return the stream commands of this client
     */
    public StreamStore stream() {
        return stream;
    }

    /**
     * One yes or no per number in very little memory, such as "was customer 1234 here today". Needs
     * the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.bitmap().setbit("visited:2030-04-01", 1234, 1);
     * }</pre>
     *
     * @return the bitmap commands of this client
     */
    public BitmapStore bitmap() {
        return bitmap;
    }

    /**
     * Counts different things approximately in little memory, such as the visitors of a page. Needs
     * the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.hyperloglog().pfadd("visitors:2030-04-01", "customer-7");
     * }</pre>
     *
     * @return the HyperLogLog commands of this client
     */
    public HyperLogLogStore hyperloglog() {
        return hyperloglog;
    }

    /**
     * Places on a map, and what is near a point. Needs the FerricStore (Elixir) server;
     * ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.geo().geoadd("shops", List.of(new GeoMember(12.4964, 41.9028, "Rome")));
     * }</pre>
     *
     * @return the geo commands of this client
     */
    public GeoStore geo() {
        return geo;
    }

    /**
     * JSON documents that you read and change in parts. Needs the FerricStore (Elixir) server;
     * ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.json().set("order:1001", "$", "{\"status\":\"paid\"}");
     * }</pre>
     *
     * @return the JSON commands of this client
     */
    public JsonStore json() {
        return json;
    }

    /**
     * Answers "have I seen this before?" in little memory, with now and then a wrong yes. Needs the
     * FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * boolean first = client.bloom().add("seen:urls", "https://example.com/pens");
     * }</pre>
     *
     * @return the Bloom filter commands of this client
     */
    public BloomFilterStore bloom() {
        return bloom;
    }

    /**
     * Like a Bloom filter, but members can be removed again. Needs the FerricStore (Elixir) server;
     * ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.cuckoo().add("coupons:used", "SPRING-10");
     * }</pre>
     *
     * @return the cuckoo filter commands of this client
     */
    public CuckooFilterStore cuckoo() {
        return cuckoo;
    }

    /**
     * Counts how often things happen in a fixed amount of memory; a count may be a little too high.
     * Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * List<Object> times = client.cms().query("searches", "blue pen");
     * }</pre>
     *
     * @return the Count-Min Sketch commands of this client
     */
    public CountMinSketchStore cms() {
        return cms;
    }

    /**
     * Keeps the most frequent items of a long flow of data, such as today's top searches. Needs the
     * FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * List<Object> top = client.topk().list("searches:today", false);
     * }</pre>
     *
     * @return the Top-K commands of this client
     */
    public TopKStore topk() {
        return topk;
    }

    /**
     * Percentiles of many measurements in little memory, such as "95 of 100 requests took less than
     * …". Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * List<Object> p95 = client.tdigest().quantile("latency:checkout", 0.95);
     * }</pre>
     *
     * @return the t-digest commands of this client
     */
    public TDigestStore tdigest() {
        return tdigest;
    }

    /**
     * Special ways to move Flows through their steps. Most programs use {@link
     * #advance(ClaimedFlow, String)} or a {@link Workflow} instead.
     *
     * @return the commands; they share this client's connection
     */
    public FlowSteps flowSteps() {
        return flowSteps;
    }

    /**
     * Moves a Flow you hold to its next state and keeps it, so you can do the next step at once.
     * {@link #transition(TransitionOptions)} is for a step that somebody else may do.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     ClaimedItem packed = client.advance(order, "packed");
     *     ClaimedItem labelled = client.advance(packed, "labelled");
     *     client.complete(CompleteOptions.builder(
     *                     labelled.id(), labelled.leaseToken(), labelled.fencingToken())
     *             .partitionKey(labelled.partitionKey())
     *             .build());
     * }
     * }</pre>
     *
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param toState the next state
     * @return the Flow <strong>with new tokens</strong> and a new lease of 30 seconds. The old
     *     tokens are worth nothing any more
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way, so nobody knows whether it was stored. Do not go on: let the lease end, and
     *     the next claim finds out
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public ClaimedItem advance(ClaimedFlow job, String toState) {
        return durableSteps.advance(DurableSteps.compact(job), toState);
    }

    /**
     * Moves a Flow you hold to its next state and keeps it for as long as you say.
     *
     * <pre>{@code
     * for (FlowRecord video : client.claimDue(
     *         ClaimDueOptions.builder("encode-video", "gpu-1").partitionKey("ANY").build())) {
     *     ClaimedItem encoding = client.advance(
     *             video, "encoding", DurableStepOptions.builder().leaseMs(600_000).build());
     * }
     * }</pre>
     *
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param toState the next state
     * @param options how long to hold the Flow
     * @return the Flow <strong>with new tokens</strong> and a new lease
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way, so nobody knows whether it was stored. Do not go on: let the lease end, and
     *     the next claim finds out
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public ClaimedItem advance(ClaimedFlow job, String toState, DurableStepOptions options) {
        return durableSteps.advance(DurableSteps.compact(job), toState, options);
    }

    /**
     * Moves a Flow you hold to its next state and keeps it, without waiting for the server.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     client.advanceAsync(order, "packed")
     *             .thenAccept(packed -> System.out.println("now in " + packed.runState()));
     * }
     * }</pre>
     *
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param toState the next state
     * @return a future with the Flow and its new tokens. It fails with the exceptions that {@link
     *     #advance(ClaimedFlow, String)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public CompletableFuture<ClaimedItem> advanceAsync(ClaimedFlow job, String toState) {
        return durableSteps.advanceAsync(DurableSteps.compact(job), toState);
    }

    /**
     * Moves a Flow you hold to its next state and keeps it for as long as you say, without waiting
     * for the server.
     *
     * <pre>{@code
     * DurableStepOptions tenMinutes = DurableStepOptions.builder().leaseMs(600_000).build();
     * for (FlowRecord video : client.claimDue(
     *         ClaimDueOptions.builder("encode-video", "gpu-1").partitionKey("ANY").build())) {
     *     client.advanceAsync(video, "encoding", tenMinutes);
     * }
     * }</pre>
     *
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param toState the next state
     * @param options how long to hold the Flow
     * @return a future with the Flow and its new tokens. It fails with the exceptions that {@link
     *     #advance(ClaimedFlow, String)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public CompletableFuture<ClaimedItem> advanceAsync(
            ClaimedFlow job, String toState, DurableStepOptions options) {
        return durableSteps.advanceAsync(DurableSteps.compact(job), toState, options);
    }

    /**
     * Does a piece of work and stores its result with the Flow, so it is not done again when the
     * worker crashes later. The Flow moves to its next state in the same moment.
     *
     * <p>The first time, {@code run} is called and its result stored. If the result is stored
     * already, {@code run} is not called and you get the stored one. Between the work and the
     * storing there is a small gap: a worker can crash after the card was charged and before the
     * result was stored. So give the other system the same idempotency key every time.
     *
     * <p>This form gives the result as the codec decodes it. Name the class with {@link
     * #step(ClaimedFlow, String, Callable, String, Class)} when you want your own type.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     DurableStepResult<Object> label = client.step(
     *             order, "buy-label:v1", () -> "label for " + order.id(), "labelled");
     *     System.out.println(label.result() + (label.replayed() ? " (bought before)" : ""));
     * }
     * }</pre>
     *
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}
     * @param toState the state the Flow goes to when the step is stored
     * @return the result, whether it was stored before, and the Flow with new tokens
     * @throws StaleLeaseException if you do not hold the Flow any more
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way, so nobody knows whether it was stored. Do not go on: let the lease end, and
     *     the next claim finds out
     * @throws FerricStoreException if the work returned {@code null}, threw a checked exception, or
     *     was stored before by a step that led to another state
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public DurableStepResult<Object> step(
            ClaimedFlow job, String name, Callable<?> run, String toState) {
        return durableSteps.step(DurableSteps.compact(job), name, run, toState);
    }

    /**
     * Does a piece of work, stores its result with the Flow, and holds the Flow for as long as you
     * say. See {@link #step(ClaimedFlow, String, Callable, String)}.
     *
     * <p>The lease is renewed before the work starts and again when the result is stored.
     *
     * <pre>{@code
     * DurableStepOptions fiveMinutes = DurableStepOptions.builder().leaseMs(300_000).build();
     * for (FlowRecord video : client.claimDue(
     *         ClaimDueOptions.builder("encode-video", "gpu-1").partitionKey("ANY").build())) {
     *     client.step(video, "encode:v1", () -> "s3://videos/" + video.id(), "encoded", fiveMinutes);
     * }
     * }</pre>
     *
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}
     * @param toState the state the Flow goes to when the step is stored
     * @param options how long to hold the Flow
     * @return the result, whether it was stored before, and the Flow with new tokens
     * @throws StaleLeaseException if you do not hold the Flow any more
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way, so nobody knows whether it was stored. Do not go on: let the lease end, and
     *     the next claim finds out
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public DurableStepResult<Object> step(
            ClaimedFlow job,
            String name,
            Callable<?> run,
            String toState,
            DurableStepOptions options) {
        return durableSteps.step(DurableSteps.compact(job), name, run, toState, options);
    }

    /**
     * Does a piece of work, stores its result with the Flow, and gives you the result as your own
     * type, the first time and when it is read back. See {@link #step(ClaimedFlow, String,
     * Callable, String)} for how a step works.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     DurableStepResult<String> charge = client.step(
     *             order, "charge:v1", () -> "receipt-" + order.id(), "charged", String.class);
     *     ClaimedItem charged = charge.job(); // use this for the next command
     * }
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}, unless the class is {@code Void.class}
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @return the result, whether it was stored before, and the Flow with new tokens
     * @throws StaleLeaseException if you do not hold the Flow any more
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way, so nobody knows whether it was stored. Do not go on: let the lease end, and
     *     the next claim finds out
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> DurableStepResult<T> step(
            ClaimedFlow job,
            String name,
            Callable<? extends T> run,
            String toState,
            Class<T> type) {
        return step(job, name, run, toState, type, DurableStepOptions.defaults());
    }

    /**
     * Does a piece of work, stores its result as your own type, and holds the Flow for as long as
     * you say. See {@link #step(ClaimedFlow, String, Callable, String)}.
     *
     * <pre>{@code
     * DurableStepOptions fiveMinutes = DurableStepOptions.builder().leaseMs(300_000).build();
     * for (FlowRecord video : client.claimDue(
     *         ClaimDueOptions.builder("encode-video", "gpu-1").partitionKey("ANY").build())) {
     *     DurableStepResult<String> encoded = client.step(video, "encode:v1",
     *             () -> "s3://videos/" + video.id(), "encoded", String.class, fiveMinutes);
     * }
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}, unless the class is {@code Void.class}
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @param options how long to hold the Flow
     * @return the result, whether it was stored before, and the Flow with new tokens
     * @throws StaleLeaseException if you do not hold the Flow any more
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way, so nobody knows whether it was stored. Do not go on: let the lease end, and
     *     the next claim finds out
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> DurableStepResult<T> step(
            ClaimedFlow job,
            String name,
            Callable<? extends T> run,
            String toState,
            Class<T> type,
            DurableStepOptions options) {
        return durableSteps.step(DurableSteps.compact(job), name, run, toState, options, type);
    }

    /**
     * Does a piece of work and reads its stored result with a decoder of yours, for types a class
     * cannot name, such as {@code List<Order>}. See {@link #step(ClaimedFlow, String, Callable,
     * String)}.
     *
     * <pre>{@code
     * DurableResultDecoder<List<String>> names = bytes -> {
     *     try {
     *         return List.of(new ObjectMapper().readValue(bytes, String[].class));
     *     } catch (java.io.IOException broken) {
     *         throw new FerricStoreException("cannot read the stored names", broken);
     *     }
     * };
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     List<String> boxes = client.step(
     *             order, "pack:v1", () -> List.of("box-1", "box-2"), "packed", names).result();
     * }
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @return the result, whether it was stored before, and the Flow with new tokens
     * @throws StaleLeaseException if you do not hold the Flow any more
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way, so nobody knows whether it was stored. Do not go on: let the lease end, and
     *     the next claim finds out
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> DurableStepResult<T> step(
            ClaimedFlow job,
            String name,
            Callable<? extends T> run,
            String toState,
            DurableResultDecoder<T> resultDecoder) {
        return step(job, name, run, toState, resultDecoder, DurableStepOptions.defaults());
    }

    /**
     * Does a piece of work, reads its stored result with a decoder of yours, and holds the Flow for
     * as long as you say. See {@link #step(ClaimedFlow, String, Callable, String)}.
     *
     * <pre>{@code
     * DurableStepOptions aMinute = DurableStepOptions.builder().leaseMs(60_000).build();
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     int weight = client.step(order, "weigh:v1", () -> 1200, "weighed",
     *             bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8)), aMinute).result();
     * }
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run the work; it must not return {@code null}
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @param options how long to hold the Flow
     * @return the result, whether it was stored before, and the Flow with new tokens
     * @throws StaleLeaseException if you do not hold the Flow any more
     * @throws DurableMutationOutcomeUnknownException if the connection broke while the result was
     *     on its way, so nobody knows whether it was stored. Do not go on: let the lease end, and
     *     the next claim finds out
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> DurableStepResult<T> step(
            ClaimedFlow job,
            String name,
            Callable<? extends T> run,
            String toState,
            DurableResultDecoder<T> resultDecoder,
            DurableStepOptions options) {
        return durableSteps.step(
                DurableSteps.compact(job), name, run, toState, options, resultDecoder);
    }

    /**
     * Does a piece of work that ends later, stores its result with the Flow and moves the Flow on,
     * without blocking a thread. It works like {@link #step(ClaimedFlow, String, Callable,
     * String)}.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     client.stepAsync(order, "buy-label:v1",
     *                     () -> CompletableFuture.supplyAsync(() -> "label for " + order.id()),
     *                     "labelled")
     *             .thenAccept(label -> System.out.println(label.result()));
     * }
     * }</pre>
     *
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already. It is called on the common pool of the JVM, so it must not
     *     block
     * @param toState the state the Flow goes to when the step is stored
     * @return a future with the result, whether it was stored before, and the Flow with new tokens.
     *     It fails with the exceptions that {@link #step(ClaimedFlow, String, Callable, String,
     *     Class)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public CompletableFuture<DurableStepResult<Object>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<?>> run,
            String toState) {
        return durableSteps.stepAsync(DurableSteps.compact(job), name, run, toState);
    }

    /**
     * Does a piece of work that ends later, and holds the Flow for as long as you say. See {@link
     * #stepAsync(ClaimedFlow, String, Supplier, String)}.
     *
     * <pre>{@code
     * DurableStepOptions fiveMinutes = DurableStepOptions.builder().leaseMs(300_000).build();
     * for (FlowRecord video : client.claimDue(
     *         ClaimDueOptions.builder("encode-video", "gpu-1").partitionKey("ANY").build())) {
     *     client.stepAsync(video, "encode:v1",
     *             () -> CompletableFuture.supplyAsync(() -> "s3://videos/" + video.id()),
     *             "encoded", fiveMinutes);
     * }
     * }</pre>
     *
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already. It is called on the common pool of the JVM, so it must not
     *     block
     * @param toState the state the Flow goes to when the step is stored
     * @param options how long to hold the Flow
     * @return a future with the result, whether it was stored before, and the Flow with new tokens.
     *     It fails with the exceptions that {@link #step(ClaimedFlow, String, Callable, String,
     *     Class)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public CompletableFuture<DurableStepResult<Object>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<?>> run,
            String toState,
            DurableStepOptions options) {
        return durableSteps.stepAsync(DurableSteps.compact(job), name, run, toState, options);
    }

    /**
     * Does a piece of work that ends later, started on a pool of yours. Use it when starting the
     * work blocks. See {@link #stepAsync(ClaimedFlow, String, Supplier, String)}.
     *
     * <pre>{@code
     * ExecutorService pool = Executors.newFixedThreadPool(4);
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     client.stepAsync(order, "buy-label:v1",
     *             () -> CompletableFuture.completedFuture("label for " + order.id()),
     *             "labelled", DurableStepOptions.defaults(), pool).join();
     * }
     * pool.shutdown();
     * }</pre>
     *
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already
     * @param toState the state the Flow goes to when the step is stored
     * @param options how long to hold the Flow
     * @param closureExecutor where {@code run} is called. It must hand the work to another thread;
     *     one that runs it in the calling thread is refused before your code runs. It is not closed
     * @return a future with the result, whether it was stored before, and the Flow with new tokens.
     *     It fails with the exceptions that {@link #step(ClaimedFlow, String, Callable, String,
     *     Class)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public CompletableFuture<DurableStepResult<Object>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<?>> run,
            String toState,
            DurableStepOptions options,
            Executor closureExecutor) {
        return durableSteps.stepAsync(
                DurableSteps.compact(job), name, run, toState, options, closureExecutor);
    }

    /**
     * Does a piece of work that ends later and gives you the result as your own type. See {@link
     * #stepAsync(ClaimedFlow, String, Supplier, String)}.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     CompletableFuture<DurableStepResult<String>> charge = client.stepAsync(order, "charge:v1",
     *             () -> CompletableFuture.supplyAsync(() -> "receipt-" + order.id()),
     *             "charged", String.class);
     * }
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already. It is called on the common pool of the JVM, so it must not
     *     block
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @return a future with the result, whether it was stored before, and the Flow with new tokens.
     *     It fails with the exceptions that {@link #step(ClaimedFlow, String, Callable, String,
     *     Class)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> CompletableFuture<DurableStepResult<T>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            Class<T> type) {
        return stepAsync(
                job,
                name,
                run,
                toState,
                type,
                DurableStepOptions.defaults(),
                java.util.concurrent.ForkJoinPool.commonPool());
    }

    /**
     * Does a piece of work that ends later, with the result as your own type, and holds the Flow
     * for as long as you say. See {@link #stepAsync(ClaimedFlow, String, Supplier, String)}.
     *
     * <pre>{@code
     * DurableStepOptions aMinute = DurableStepOptions.builder().leaseMs(60_000).build();
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     client.stepAsync(order, "charge:v1",
     *             () -> CompletableFuture.supplyAsync(() -> "receipt-" + order.id()),
     *             "charged", String.class, aMinute);
     * }
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already. It is called on the common pool of the JVM, so it must not
     *     block
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @param options how long to hold the Flow
     * @return a future with the result, whether it was stored before, and the Flow with new tokens.
     *     It fails with the exceptions that {@link #step(ClaimedFlow, String, Callable, String,
     *     Class)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> CompletableFuture<DurableStepResult<T>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            Class<T> type,
            DurableStepOptions options) {
        return stepAsync(
                job,
                name,
                run,
                toState,
                type,
                options,
                java.util.concurrent.ForkJoinPool.commonPool());
    }

    /**
     * Does a piece of work that ends later, with the result as your own type, started on a pool of
     * yours. See {@link #stepAsync(ClaimedFlow, String, Supplier, String)}.
     *
     * <pre>{@code
     * ExecutorService pool = Executors.newFixedThreadPool(4);
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     client.stepAsync(order, "charge:v1",
     *             () -> CompletableFuture.completedFuture("receipt-" + order.id()),
     *             "charged", String.class, DurableStepOptions.defaults(), pool).join();
     * }
     * pool.shutdown();
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already
     * @param toState the state the Flow goes to when the step is stored
     * @param type the class of the result; {@code Void.class} for work without one
     * @param options how long to hold the Flow
     * @param closureExecutor where {@code run} is called. It must hand the work to another thread;
     *     one that runs it in the calling thread is refused before your code runs. It is not closed
     * @return a future with the result, whether it was stored before, and the Flow with new tokens.
     *     It fails with the exceptions that {@link #step(ClaimedFlow, String, Callable, String,
     *     Class)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> CompletableFuture<DurableStepResult<T>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            Class<T> type,
            DurableStepOptions options,
            Executor closureExecutor) {
        return durableSteps.stepAsync(
                DurableSteps.compact(job), name, run, toState, options, closureExecutor, type);
    }

    /**
     * Does a piece of work that ends later and reads its stored result with a decoder of yours. See
     * {@link #stepAsync(ClaimedFlow, String, Supplier, String)}.
     *
     * <pre>{@code
     * DurableResultDecoder<Integer> grams =
     *         bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     client.stepAsync(order, "weigh:v1",
     *             () -> CompletableFuture.completedFuture(1200), "weighed", grams);
     * }
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already. It is called on the common pool of the JVM, so it must not
     *     block
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @return a future with the result, whether it was stored before, and the Flow with new tokens.
     *     It fails with the exceptions that {@link #step(ClaimedFlow, String, Callable, String,
     *     Class)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> CompletableFuture<DurableStepResult<T>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            DurableResultDecoder<T> resultDecoder) {
        return stepAsync(
                job,
                name,
                run,
                toState,
                resultDecoder,
                DurableStepOptions.defaults(),
                java.util.concurrent.ForkJoinPool.commonPool());
    }

    /**
     * Does a piece of work that ends later, reads its stored result with a decoder of yours, and
     * holds the Flow for as long as you say. See {@link #stepAsync(ClaimedFlow, String, Supplier,
     * String)}.
     *
     * <pre>{@code
     * DurableResultDecoder<Integer> grams =
     *         bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     client.stepAsync(order, "weigh:v1", () -> CompletableFuture.completedFuture(1200),
     *             "weighed", grams, DurableStepOptions.builder().leaseMs(60_000).build());
     * }
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already. It is called on the common pool of the JVM, so it must not
     *     block
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @param options how long to hold the Flow
     * @return a future with the result, whether it was stored before, and the Flow with new tokens.
     *     It fails with the exceptions that {@link #step(ClaimedFlow, String, Callable, String,
     *     Class)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> CompletableFuture<DurableStepResult<T>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            DurableResultDecoder<T> resultDecoder,
            DurableStepOptions options) {
        return stepAsync(
                job,
                name,
                run,
                toState,
                resultDecoder,
                options,
                java.util.concurrent.ForkJoinPool.commonPool());
    }

    /**
     * Does a piece of work that ends later, with a decoder of yours, started on a pool of yours.
     * See {@link #stepAsync(ClaimedFlow, String, Supplier, String)}.
     *
     * <pre>{@code
     * ExecutorService pool = Executors.newFixedThreadPool(4);
     * DurableResultDecoder<Integer> grams =
     *         bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     client.stepAsync(order, "weigh:v1", () -> CompletableFuture.completedFuture(1200),
     *             "weighed", grams, DurableStepOptions.defaults(), pool).join();
     * }
     * pool.shutdown();
     * }</pre>
     *
     * @param <T> the class of the result
     * @param job the Flow you hold. It must know the state it was claimed from: a {@link
     *     FlowRecord} from {@link #claimDue(ClaimDueOptions)} does, a {@link ClaimedItem} only with
     *     {@link ClaimDueOptions.Builder#includeState(boolean)}
     * @param name the name of the step. It is how the server finds the stored result again, so
     *     never change it for work that is under way; add a version, such as {@code charge:v1}
     * @param run starts the work and gives a stage that ends with the result. It is not called when
     *     the result is stored already
     * @param toState the state the Flow goes to when the step is stored
     * @param resultDecoder makes your type from the stored bytes; it is used the first time too
     * @param options how long to hold the Flow
     * @param closureExecutor where {@code run} is called. It must hand the work to another thread;
     *     one that runs it in the calling thread is refused before your code runs. It is not closed
     * @return a future with the result, whether it was stored before, and the Flow with new tokens.
     *     It fails with the exceptions that {@link #step(ClaimedFlow, String, Callable, String,
     *     Class)} throws
     * @throws IllegalArgumentException if the Flow does not say which state it was claimed from, or
     *     a name is blank
     */
    public <T> CompletableFuture<DurableStepResult<T>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<? extends T>> run,
            String toState,
            DurableResultDecoder<T> resultDecoder,
            DurableStepOptions options,
            Executor closureExecutor) {
        return durableSteps.stepAsync(
                DurableSteps.compact(job),
                name,
                run,
                toState,
                options,
                closureExecutor,
                resultDecoder);
    }

    /**
     * Counts Flows and lists their attributes, for a dashboard.
     *
     * @return the commands; they share this client's connection
     */
    public FlowInsights flowInsights() {
        return flowInsights;
    }

    /**
     * Makes Flows at a time or again and again, such as a report on weekdays at nine.
     *
     * @return the commands; they share this client's connection
     */
    public FlowSchedules flowSchedules() {
        return flowSchedules;
    }

    /**
     * Approvals, budgets, limits and circuits that all your workers share.
     *
     * @return the commands; they share this client's connection
     */
    public FlowGovernance flowGovernance() {
        return flowGovernance;
    }

    /**
     * Tries another prompt or a fix on copies of a Flow, without touching the original.
     *
     * @return the commands; they share this client's connection
     */
    public FlowForks flowForks() {
        return flowForks;
    }

    /**
     * Starts a transaction: key-value commands that take effect together. Needs the FerricStore
     * (Elixir) server and a {@code ferric://} address; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * try (FerricStoreTransaction sale = client.transaction()) {
     *     sale.command("DECR", "{pen}:stock").command("INCR", "{pen}:sold");
     *     sale.execute();
     * }
     * }</pre>
     *
     * @return the transaction, on a connection of its own
     * @throws IllegalStateException if this client uses HTTP
     */
    public FerricStoreTransaction transaction() {
        return transaction(List.of());
    }

    /**
     * Starts a transaction that is only carried out when nobody else changes the given keys in the
     * meantime.
     *
     * <p>Use it for "read, think, write": read the value after this call, add your commands, and
     * execute. If the result is empty, someone was faster and nothing was done, so start again.
     * Needs the FerricStore (Elixir) server and a {@code ferric://} address.
     *
     * <pre>{@code
     * try (FerricStoreTransaction sale = client.transaction(List.of("{pen}:stock"))) {
     *     if (client.kv().get("{pen}:stock") != null) {
     *         sale.command("DECR", "{pen}:stock").command("INCR", "{pen}:sold");
     *     }
     *     boolean done = !sale.execute().isEmpty();
     * }
     * }</pre>
     *
     * @param watchKeys the keys to watch; all in the same hash slot, so give them a common part in
     *     braces
     * @return the transaction, on a connection of its own
     * @throws IllegalStateException if this client uses HTTP
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public FerricStoreTransaction transaction(List<String> watchKeys) {
        return new FerricStoreTransaction(sessionFactory(), codec, List.copyOf(watchKeys));
    }

    /**
     * Opens a session that listens to messages of other programs. Needs the FerricStore (Elixir)
     * server and a {@code ferric://} address; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * try (FerricStorePubSub session = client.pubsubSession()) {
     *     session.subscribe("prices:changed");
     *     PubSubMessage changed = session.getMessage(Duration.ofSeconds(1));
     * }
     * }</pre>
     *
     * @return the session, on a connection of its own; close it when you stop listening
     * @throws IllegalStateException if this client uses HTTP
     */
    public FerricStorePubSub pubsubSession() {
        return new FerricStorePubSub(sessionFactory(), codec);
    }

    /**
     * Asks the server for a sign of life. Use it for the health check of your program.
     *
     * <pre>{@code
     * try {
     *     client.ping();
     * } catch (FerricStoreException down) {
     *     System.err.println("the server does not answer: " + down.getMessage());
     * }
     * }</pre>
     *
     * @return {@code PONG} as {@code byte[]}
     * @throws FerricStoreException if the server does not answer
     */
    public Object ping() {
        return command("PING");
    }

    /**
     * Asks the server for a sign of life and gets your own text back, so you can match answer and
     * question.
     *
     * <pre>{@code
     * byte[] same = (byte[]) client.ping("check-17");
     * }</pre>
     *
     * @param message the text to get back
     * @return the text as {@code byte[]}
     * @throws FerricStoreException if the server does not answer
     */
    public Object ping(Object message) {
        return command("PING", message);
    }

    /**
     * Sends a text to the server and gets it back, to test a connection by hand. Needs the
     * FerricStore (Elixir) server; ferricstore2 knows {@link #ping(Object)}.
     *
     * <pre>{@code
     * byte[] same = (byte[]) client.echo("hello");
     * }</pre>
     *
     * @param message the text to get back
     * @return the text as {@code byte[]}
     */
    public Object echo(Object message) {
        return command("ECHO", message);
    }

    /**
     * Counts all keys of the server. Needs the FerricStore (Elixir) server; ferricstore2 has only
     * Flows.
     *
     * <pre>{@code
     * System.out.println(client.dbsize() + " keys");
     * }</pre>
     *
     * @return the number of keys
     */
    public long dbsize() {
        return Resp.number(command("DBSIZE"));
    }

    /**
     * <strong>Removes every key of the server.</strong> There is no way back; use it between tests
     * only. Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.flushdb();
     * }</pre>
     *
     * @param options leave them out; {@code ASYNC} and {@code SYNC} are accepted and do the same
     * @return {@code true} when everything is removed
     */
    public boolean flushdb(Object... options) {
        return CommandArgs.ok(command(prefix("FLUSHDB", options)));
    }

    /**
     * <strong>Removes every key of the server</strong>, exactly like {@link #flushdb(Object...)}.
     * It exists for programs that expect both names.
     *
     * <pre>{@code
     * client.flushall();
     * }</pre>
     *
     * @param options leave them out; {@code ASYNC} and {@code SYNC} are accepted and do the same
     * @return {@code true} when everything is removed
     */
    public boolean flushall(Object... options) {
        return CommandArgs.ok(command(prefix("FLUSHALL", options)));
    }

    /**
     * Describes the commands the server knows. Use it to see whether a server is new enough for a
     * command. Needs the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * List<?> known = (List<?>) client.commandInfo("CAS");
     * boolean hasCas = known.get(0) != null;
     * }</pre>
     *
     * @param names the commands to describe; none given means all of them
     * @return a list with one description for each command, {@code null} for a command the server
     *     does not know
     */
    public Object commandInfo(String... names) {
        List<Object> command = args("COMMAND");
        if (names.length > 0) {
            command.add("INFO");
            command.addAll(List.of(names));
        }
        return command(command);
    }

    /**
     * Looks at the commands that took the server unusually long. Needs the FerricStore (Elixir)
     * server.
     *
     * <pre>{@code
     * List<?> slowest = (List<?>) client.slowlog("GET", 10);
     * }</pre>
     *
     * @param subcommand {@code GET} for the entries, {@code LEN} for their number, {@code RESET} to
     *     empty the log
     * @param arguments for {@code GET}, how many entries
     * @return for {@code GET} a list of entries: number, time in microseconds since 1970, duration
     *     in microseconds, and the command
     */
    public Object slowlog(String subcommand, Object... arguments) {
        List<Object> command = args("SLOWLOG", subcommand);
        command.addAll(List.of(arguments));
        return command(command);
    }

    /**
     * Tells how much memory a key needs, to find the ones that are too large. Needs the FerricStore
     * (Elixir) server.
     *
     * <pre>{@code
     * Long bytes = (Long) client.memory("USAGE", "cart:42");
     * }</pre>
     *
     * @param subcommand {@code USAGE}
     * @param arguments the key
     * @return the estimated number of bytes as a {@code Long}
     */
    public Object memory(String subcommand, Object... arguments) {
        List<Object> command = args("MEMORY", subcommand);
        command.addAll(List.of(arguments));
        return command(command);
    }

    /**
     * Reads or changes settings of the running server. Needs the FerricStore (Elixir) server and a
     * user who may do this.
     *
     * <pre>{@code
     * List<?> namesAndValues = (List<?>) client.config("GET", "slowlog*");
     * }</pre>
     *
     * @param subcommand {@code GET}, {@code SET}, {@code RESETSTAT} or {@code REWRITE}
     * @param arguments for {@code GET} a pattern of names; for {@code SET} a name and its new value
     * @return for {@code GET} a flat list of names and values, each a {@code byte[]}; otherwise
     *     {@code OK}
     */
    public Object config(String subcommand, Object... arguments) {
        List<Object> command = args("CONFIG", subcommand);
        command.addAll(List.of(arguments));
        return command(command);
    }

    /**
     * Sends a message to everyone who listens on a channel at this moment. It is not stored. Needs
     * the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.publish("prices:changed", "pen");
     * }</pre>
     *
     * @param channel the channel, any name you like
     * @param message the content; encoded by the client's codec
     * @return how many listeners got it; 0 means that nobody did
     * @throws IllegalArgumentException if the channel is blank
     * @see #pubsubSession()
     */
    public long publish(String channel, Object message) {
        FlowValidation.requireText(channel, "channel");
        return Resp.number(command("PUBLISH", channel, codec.encode(message)));
    }

    /**
     * Sends a message on a shard channel. Only listeners of {@link
     * FerricStorePubSub#ssubscribe(String...)} get it, not those of {@link
     * FerricStorePubSub#subscribe(String...)}. Needs the FerricStore (Elixir) server; ferricstore2
     * has only Flows.
     *
     * <pre>{@code
     * client.spublish("cache:prices", "pen");
     * }</pre>
     *
     * @param channel the shard channel
     * @param message the content; encoded by the client's codec
     * @return how many listeners got it
     * @throws IllegalArgumentException if the channel is blank
     */
    public long spublish(String channel, Object message) {
        FlowValidation.requireText(channel, "channel");
        return Resp.number(command("SPUBLISH", channel, codec.encode(message)));
    }

    /**
     * Tells who listens to which channel, for example to skip work that nobody would hear about.
     * Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * List<?> channelAndListeners = (List<?>) client.pubsub("NUMSUB", "prices:changed");
     * }</pre>
     *
     * @param subcommand {@code CHANNELS} for the names in use, {@code NUMSUB} for listeners per
     *     channel, {@code NUMPAT} for the number of patterns
     * @param arguments a pattern for {@code CHANNELS}, channels for {@code NUMSUB}
     * @return a list, or a number for {@code NUMPAT}
     */
    public Object pubsub(String subcommand, Object... arguments) {
        List<Object> command = args("PUBSUB", subcommand);
        command.addAll(List.of(arguments));
        return command(command);
    }

    /**
     * Creates one Flow: a durable piece of work that a worker will claim.
     *
     * <p>The order is stored before you answer the customer, so it survives a crash:
     *
     * <pre>{@code
     * client.create(CreateOptions.builder("order-1001", "ship-order")
     *         .partitionKey("customer-7")
     *         .payload(Map.of("items", List.of("lamp"), "address", "12 Elm Street"))
     *         .idempotent(true)
     *         .build());
     * }</pre>
     *
     * @param options the Flow; {@link CreateOptions#builder(String, String)} makes them
     * @return {@code OK} as {@code byte[]}, or the {@link FlowRecord} when the options ask for it
     * @throws FlowAlreadyExistsException if the id is taken and {@link
     *     CreateOptions.Builder#idempotent(boolean)} is not set
     * @throws NativeServerException if the id is taken by a Flow with other content although {@code
     *     idempotent} is set, with the text "flow idempotency conflict"
     * @throws OverloadedException if the server is too busy; try again later
     */
    public Object create(CreateOptions options) {
        Long now = given(options.nowMs());
        Long runAt = options.runAtMs() == 0 ? now : given(options.runAtMs());
        List<Object> cmd =
                args(
                        "FLOW.CREATE",
                        options.id(),
                        "TYPE",
                        options.type(),
                        "STATE",
                        defaultState(options.state()));
        append(cmd, "NOW", now);
        append(cmd, "PARTITION", options.partitionKey());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "PARENT_FLOW_ID", options.parentFlowId());
        append(cmd, "ROOT_FLOW_ID", options.rootFlowId());
        append(cmd, "CORRELATION_ID", options.correlationId());
        append(cmd, "RUN_AT", runAt);
        append(cmd, "PRIORITY", options.priority());
        appendBool(cmd, "IDEMPOTENT", options.idempotent());
        append(cmd, "RETENTION_TTL_MS", options.retentionTtlMs());
        FlowMaxActive.append(cmd, options.maxActiveMs());
        appendEntries(cmd, "ATTRIBUTE", options.attributes());
        appendEntries(cmd, "STATE_META", options.stateMeta());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        Object response = command(cmd);
        return options.returnRecord()
                ? recordOrGet(response, options.id(), options.partitionKey())
                : response;
    }

    /**
     * Creates one Flow under another id than the options carry, so one set of options serves for
     * many.
     *
     * <pre>{@code
     * CreateOptions reminder = CreateOptions.builder("", "send-reminder").priority(1).build();
     * client.enqueue("reminder-ann", reminder);
     * client.enqueue("reminder-bob", reminder);
     * }</pre>
     *
     * @param id the name of the Flow
     * @param options everything else; the id in them is ignored
     * @return {@code OK} as {@code byte[]}, or the {@link FlowRecord} when the options ask for it
     * @throws FlowAlreadyExistsException if the id is taken and the options do not say {@code
     *     idempotent}
     */
    public Object enqueue(String id, CreateOptions options) {
        CreateOptions.Builder builder =
                CreateOptions.builder(id, options.type())
                        .state(options.state() == null ? "queued" : options.state())
                        .payload(options.payload())
                        .partitionKey(options.partitionKey())
                        .parentFlowId(options.parentFlowId())
                        .rootFlowId(options.rootFlowId())
                        .correlationId(options.correlationId())
                        .runAtMs(options.runAtMs())
                        .nowMs(options.nowMs())
                        .maxActiveMs(options.maxActiveMs())
                        .attributes(options.attributes())
                        .stateMeta(options.stateMeta())
                        .values(options.values())
                        .valueRefs(options.valueRefs())
                        .returnRecord(options.returnRecord());
        if (options.priority() != null) {
            builder.priority(options.priority());
        }
        if (options.idempotent() != null) {
            builder.idempotent(options.idempotent());
        }
        if (options.retentionTtlMs() != null) {
            builder.retentionTtlMs(options.retentionTtlMs());
        }
        return create(builder.build());
    }

    /**
     * Creates many Flows with one request, which is much faster than one by one.
     *
     * <p><strong>Look at the answer.</strong> When some Flows were refused, for example because
     * their id is taken, this method does not throw: it returns a list that says which.
     *
     * <p>A newsletter with one mail for each reader:
     *
     * <pre>{@code
     * List<CreateItem> mails = List.of(
     *         new CreateItem("letter-5-ann", "ann@example.com"),
     *         new CreateItem("letter-5-bob", "bob@example.com"));
     * Object answer = client.createMany(
     *         CreateManyOptions.builder("send-email", mails).independent(true).build());
     * if (answer instanceof List<?> results) {
     *     long refused = results.stream().filter(result -> result instanceof List<?>).count();
     *     System.out.println(refused + " of " + results.size() + " mails were not created");
     * }
     * }</pre>
     *
     * @param options the Flows; {@link CreateManyOptions#builder(String, List)} makes them
     * @return {@code OK} as {@code byte[]} when all went well. Otherwise, and always with {@code
     *     independent}, a list with one entry for each Flow in the same order: {@code ok}, or a
     *     list of {@code error} and the reason. An empty list when there was nothing to send
     * @throws FlowAlreadyExistsException if all Flows are in one partition you named, {@code
     *     independent} is not set and an id is taken; then none was created
     * @throws IllegalArgumentException if the items do not fit together
     */
    public Object createMany(CreateManyOptions options) {
        if (options.items().isEmpty()) {
            return List.of();
        }
        long now = batchTime(options.nowMs());
        long runAt = options.runAtMs() == 0 ? now : options.runAtMs();
        boolean anyPartition =
                options.items().stream()
                        .anyMatch(
                                item ->
                                        item.partitionKey() != null
                                                && !item.partitionKey().isEmpty());
        String wirePartition =
                options.partitionKey() != null && !options.partitionKey().isEmpty()
                        ? options.partitionKey()
                        : anyPartition ? "MIXED" : "AUTO";
        List<Object> cmd =
                args(
                        "FLOW.CREATE_MANY",
                        wirePartition,
                        "TYPE",
                        options.type(),
                        "STATE",
                        defaultState(options.state()),
                        "NOW",
                        now);
        append(cmd, "RUN_AT", runAt);
        append(cmd, "PRIORITY", options.priority());
        appendBool(cmd, "IDEMPOTENT", options.idempotent());
        appendBool(cmd, "INDEPENDENT", options.independent());
        append(cmd, "RETENTION_TTL_MS", options.retentionTtlMs());
        FlowMaxActive.append(cmd, options.maxActiveMs());
        appendEntries(cmd, "ATTRIBUTE", options.attributes());
        appendEntries(cmd, "STATE_META", options.stateMeta());
        boolean mapped = options.items().stream().anyMatch(item -> item.maxActiveMs() != null);
        boolean extended =
                options.items().stream()
                        .anyMatch(item -> !item.values().isEmpty() || !item.valueRefs().isEmpty());
        if (mapped) {
            cmd.add("ITEMS_MAPS");
            cmd.add(options.items().size());
            for (CreateItem item : options.items()) {
                cmd.add(createItemMap(item, options));
            }
        } else if (extended) {
            cmd.add("ITEMS_EXT");
            cmd.add(options.items().size());
            for (CreateItem item : options.items()) {
                cmd.add(item.id());
                cmd.add("MIXED".equals(wirePartition) ? requiredPartition(item) : "-");
                cmd.add(Encoded.of(codec, item.payload()));
                appendNamedCounts(
                        cmd,
                        mergeValues(options.values(), item.values()),
                        mergeRefs(options.valueRefs(), item.valueRefs()));
            }
        } else {
            appendNamedValues(cmd, codec, options.values(), options.valueRefs());
            cmd.add("ITEMS");
            for (CreateItem item : options.items()) {
                cmd.add(item.id());
                if ("MIXED".equals(wirePartition)) {
                    cmd.add(requiredPartition(item));
                }
                cmd.add(Encoded.of(codec, item.payload()));
            }
        }
        return command(cmd);
    }

    /**
     * Creates a Flow and claims it in the same step, for work you begin at once. If your program
     * crashes, the lease ends and another worker goes on.
     *
     * <p>An agent answers a question right away:
     *
     * <pre>{@code
     * FlowRecord question = client.startAndClaim(
     *         StartAndClaimOptions.builder("question-7", "answer-question", "thinking", "agent-1")
     *                 .payload("Why is the sky blue?")
     *                 .build());
     * client.complete(CompleteOptions.builder(
     *                 question.id(), question.leaseToken(), question.fencingToken())
     *         .partitionKey(question.partitionKey())
     *         .result("Scattering.")
     *         .build());
     * }</pre>
     *
     * @param options the Flow, its first state and your name
     * @return the Flow with your tokens. Its payload is {@code null} here: you have it already
     * @throws FlowAlreadyExistsException if the id is taken
     */
    public FlowRecord startAndClaim(StartAndClaimOptions options) {
        List<Object> cmd =
                args(
                        "FLOW.START_AND_CLAIM",
                        options.id(),
                        "TYPE",
                        options.type(),
                        "INITIAL_STATE",
                        options.initialState(),
                        "WORKER",
                        options.worker(),
                        "LEASE_MS",
                        options.leaseMs());
        append(cmd, "NOW", given(options.nowMs()));
        append(cmd, "PARTITION", options.partitionKey());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "PARENT_FLOW_ID", options.parentFlowId());
        append(cmd, "ROOT_FLOW_ID", options.rootFlowId());
        append(cmd, "CORRELATION_ID", options.correlationId());
        append(cmd, "PRIORITY", options.priority());
        append(cmd, "RETENTION_TTL_MS", options.retentionTtlMs());
        FlowMaxActive.append(cmd, options.maxActiveMs());
        appendEntries(cmd, "ATTRIBUTE", options.attributes());
        appendEntries(cmd, "STATE_META", options.stateMeta());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        FlowRecord record = Resp.optionalRecord(command(cmd), codec);
        // The caller sent the payload: a record that left it out gets it back.
        if (record != null
                && record.payloadOmitted()
                && record.payload() == null
                && options.payload() != null) {
            return record.withPayload(options.payload());
        }
        return record;
    }

    /**
     * Stores a value on its own, so many Flows can use it without a copy each. With an owner it
     * becomes a named value of that Flow.
     *
     * <p>One contract, a thousand mails about it. Value and Flows must be in the same partition:
     *
     * <pre>{@code
     * Map<String, Object> contract = client.valuePut("a very long text", null, null, "contracts", 86_400_000L);
     * String reference = new String((byte[]) contract.get("ref"), StandardCharsets.UTF_8);
     * client.create(CreateOptions.builder("contract-mail-1", "send-email")
     *         .partitionKey("contracts")
     *         .valueRef("contract", reference)
     *         .build());
     * }</pre>
     *
     * @param value any object your codec can encode
     * @param name with an owner: the name in that Flow; otherwise {@code null}
     * @param ownerFlowId the Flow it belongs to; {@code null} for a value of its own
     * @param partitionKey the partition of the owner, or of the Flows that will use the value: a
     *     Flow of another partition is refused with "CROSSSLOT". {@code null} for an owner without
     *     a partition, or a value you only read with {@link #valueMGet(List)}
     * @param ttlMs how long to keep it, in milliseconds; {@code null} keeps it with its owner, or
     *     without an end
     * @return {@code ref}, the reference for {@link #valueMGet(List)} and {@code valueRef}, and
     *     facts about the value. Text in the answer is undecoded {@code byte[]}.
     * @throws NativeServerException if the owner has another value under this name already
     */
    public Map<String, Object> valuePut(
            Object value, String name, String ownerFlowId, String partitionKey, Long ttlMs) {
        return valuePut(value, name, ownerFlowId, partitionKey, ttlMs, null);
    }

    /**
     * Stores a value, and says whether it may replace one that is there.
     *
     * <p>Keep a draft with the Flow and change it as you go:
     *
     * <pre>{@code
     * client.valuePut("Dear Ann,", "draft", "letter-5", "letters", null, true);
     * client.valuePut("Dear Ann, welcome!", "draft", "letter-5", "letters", null, true);
     * }</pre>
     *
     * @param value any object your codec can encode
     * @param name with an owner: the name in that Flow; otherwise {@code null}
     * @param ownerFlowId the Flow it belongs to; {@code null} for a value of its own
     * @param partitionKey the partition of the owner, or of the Flows that will use the value: a
     *     Flow of another partition is refused with "CROSSSLOT". {@code null} for an owner without
     *     a partition, or a value you only read with {@link #valueMGet(List)}
     * @param ttlMs how long to keep it, in milliseconds; {@code null} keeps it with its owner, or
     *     without an end
     * @param override {@code true} replaces a value with the same name; {@code null} or {@code
     *     false} refuses to
     * @return {@code ref}, the reference for {@link #valueMGet(List)} and {@code valueRef}, and
     *     facts about the value. Text in the answer is undecoded {@code byte[]}.
     * @throws NativeServerException if the owner has another value under this name and {@code
     *     override} is not {@code true}
     */
    public Map<String, Object> valuePut(
            Object value,
            String name,
            String ownerFlowId,
            String partitionKey,
            Long ttlMs,
            Boolean override) {
        List<Object> cmd = args("FLOW.VALUE.PUT", Encoded.of(codec, value));
        append(cmd, "PARTITION", partitionKey);
        append(cmd, "OWNER_FLOW_ID", ownerFlowId);
        append(cmd, "NAME", name);
        appendBool(cmd, "OVERRIDE", override);
        append(cmd, "TTL", ttlMs);
        return Resp.parseKv(command(cmd));
    }

    /**
     * Reads stored values by their references: payloads, results, errors and named values. Any of
     * them, of any size.
     *
     * <p>What came out of the order?
     *
     * <pre>{@code
     * FlowRecord order = client.get("order-1001", "customer-7");
     * if (order != null && order.raw().get("result_ref") instanceof byte[] reference) {
     *     Object result = client.valueMGet(
     *             List.of(new String(reference, StandardCharsets.UTF_8))).get(0);
     * }
     * }</pre>
     *
     * @param refs the references, such as {@link FlowRecord#payloadRef()}, or {@code result_ref}
     *     and {@code error_ref} in {@link FlowRecord#raw()}
     * @return the values in the same order, decoded; {@code null} for one that is gone
     */
    public List<Object> valueMGet(List<String> refs) {
        return valueMGet(refs, null);
    }

    /**
     * Reads stored values by their references, but leaves out large ones.
     *
     * <pre>{@code
     * FlowRecord order = client.get("order-1001", "customer-7");
     * if (order != null && order.payloadRef() != null) {
     *     Object payload = client.valueMGet(List.of(order.payloadRef()), 10_000L).get(0);
     *     if (payload instanceof Map<?, ?> large && Boolean.TRUE.equals(large.get("value_omitted"))) {
     *         System.out.println("too large to show: " + large.get("value_size") + " bytes");
     *     }
     * }
     * }</pre>
     *
     * @param refs the references
     * @param maxBytes the largest value to bring; {@code null} for no limit
     * @return the values in the same order, decoded; {@code null} for one that is gone, and a map
     *     with {@code ref}, {@code value_size} and {@code value_omitted} for one that is too large
     */
    public List<Object> valueMGet(List<String> refs, Long maxBytes) {
        if (refs.isEmpty()) {
            return List.of();
        }
        List<Object> cmd = args("FLOW.VALUE.MGET");
        cmd.addAll(refs);
        append(
                cmd,
                "MAX_BYTES",
                Objects.requireNonNullElse(maxBytes, DurableSteps.WHOLE_VALUE_BYTES));
        return Resp.list(command(cmd)).stream()
                .map(item -> item instanceof byte[] bytes ? codec.decode(bytes) : item)
                .toList();
    }

    /**
     * Tells a Flow that something happened and leaves values with it. This short form cannot move
     * the Flow: pass {@code null} for {@code transitionTo}, or use {@link #signal(String,
     * SignalOptions)}.
     *
     * <pre>{@code
     * client.signal("ticket-9", "customer-wrote", null, "customer-7", Map.of("last-mail", "any news?"));
     * }</pre>
     *
     * @param id the Flow
     * @param signal what happened, a name of your own
     * @param transitionTo {@code null}; a move must say from which state
     * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
     *     without one
     * @param values named values to leave with the Flow; {@code null} for none
     * @return {@code OK} as {@code byte[]}
     * @throws FlowNotFoundException if there is no such Flow in this partition
     */
    public Object signal(
            String id,
            String signal,
            String transitionTo,
            String partitionKey,
            Map<String, ?> values) {
        return signal(id, signal, transitionTo, partitionKey, values, List.of());
    }

    /**
     * Tells a Flow that something happened and moves it on.
     *
     * <p>The payment came in, so the order can be packed:
     *
     * <pre>{@code
     * client.signal("order-1001", "paid", "paid", "customer-7",
     *         Map.of("receipt", "R-556"), List.of("waiting-for-payment"));
     * }</pre>
     *
     * @param id the Flow
     * @param signal what happened, a name of your own
     * @param transitionTo the state the Flow goes to; {@code null} leaves it where it is
     * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
     *     without one
     * @param values named values to leave with the Flow; {@code null} for none
     * @param ifStates only if the Flow is in one of these states; needed with {@code transitionTo}.
     *     {@code null} or an empty list allows every state
     * @return {@code OK} as {@code byte[]}
     * @throws FlowNotFoundException if there is no such Flow in this partition
     * @throws FlowWrongStateException if the Flow is in none of these states
     */
    public Object signal(
            String id,
            String signal,
            String transitionTo,
            String partitionKey,
            Map<String, ?> values,
            List<String> ifStates) {
        SignalOptions.Builder options = SignalOptions.builder(signal).partitionKey(partitionKey);
        if (ifStates != null) {
            ifStates.forEach(options::ifState);
        }
        if (transitionTo != null) {
            options.transitionTo(transitionTo);
        }
        if (values != null) {
            values.forEach(options::value);
        }
        return signal(id, options.build());
    }

    /**
     * Tells a waiting Flow that something happened outside: the money arrived, a person decided, a
     * parcel was scanned. No worker needs to hold the Flow for this.
     *
     * <p>Give the event's own id as {@link SignalOptions.Builder#idempotencyKey(String)}, and an
     * event that arrives twice counts once. When the first one moved the Flow on, FerricStore
     * answers the second with a {@link FlowWrongStateException}; ferricstore2 answers {@code OK}.
     *
     * <pre>{@code
     * client.signal("order-1001", SignalOptions.builder("paid")
     *         .partitionKey("customer-7")
     *         .ifState("waiting-for-payment")
     *         .transitionTo("paid")
     *         .idempotencyKey("evt_81")
     *         .build());
     * }</pre>
     *
     * @param id the Flow
     * @param options what happened, and what the Flow does then
     * @return {@code OK} as {@code byte[]}
     * @throws FlowNotFoundException if there is no such Flow in this partition
     * @throws FlowWrongStateException if the Flow is in none of the states that {@link
     *     SignalOptions.Builder#ifState(String)} allows
     * @throws NativeServerException if the idempotency key was used before with other content
     */
    public Object signal(String id, SignalOptions options) {
        if (options.transitionTo() != null && options.ifStates().isEmpty()) {
            throw new IllegalArgumentException(
                    "a signal that moves a Flow must say from which states: add ifState");
        }
        List<Object> cmd = args("FLOW.SIGNAL", id, "SIGNAL", options.signal());
        append(cmd, "PARTITION", options.partitionKey());
        append(cmd, "IDEMPOTENCY", options.idempotencyKey());
        options.ifStates().forEach(ifState -> append(cmd, "IF_STATE", ifState));
        append(cmd, "TRANSITION_TO", options.transitionTo());
        append(cmd, "RUN_AT", options.runAtMs());
        append(cmd, "NOW", options.nowMs());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        appendNames(cmd, "DROP_VALUE", options.dropValues());
        appendNames(cmd, "OVERRIDE_VALUE", options.overrideValues());
        return command(cmd);
    }

    /**
     * Takes Flows that are ready, with their payloads, and holds them for you. Nobody else gets
     * them until your lease ends.
     *
     * <p>End each of them with {@link #complete(CompleteOptions)}, {@link #retry(RetryOptions)},
     * {@link #fail(FailOptions)} or {@link #transition(TransitionOptions)}, and pass on its
     * partition key and both tokens. If you do nothing, or your program crashes, another worker
     * gets the Flow when the lease ends.
     *
     * <p>A {@link QueueWorker} or a {@link WorkflowWorker} does this loop for you.
     *
     * <pre>{@code
     * ClaimDueOptions next = ClaimDueOptions.builder("send-email", "mailer-1")
     *         .partitionKey("ANY")
     *         .limit(10)
     *         .blockMs(5_000)
     *         .build();
     * for (FlowRecord mail : client.claimDue(next)) {
     *     sendEmail(String.valueOf(mail.payload()));
     *     client.complete(CompleteOptions.builder(mail.id(), mail.leaseToken(), mail.fencingToken())
     *             .partitionKey(mail.partitionKey())
     *             .build());
     * }
     * }</pre>
     *
     * @param options which Flows, how many, and for how long
     * @return the Flows you hold now; empty when nothing was ready
     * @throws IllegalArgumentException if the options do not fit together, or use {@link
     *     ClaimDueOptions.Builder#valueMaxBytes(long)}
     * @throws OverloadedException if the server is too busy; wait a little and ask again
     */
    public List<FlowRecord> claimDue(ClaimDueOptions options) {
        List<Object> cmd = claimCommand("FLOW.CLAIM_DUE", options);
        Object raw;
        try {
            raw = command(cmd);
        } catch (FerricStoreException error) {
            throw ClaimPreference.translateHttpRefusal(options, error);
        }
        return OmittedPayloads.hydrate(Resp.records(raw, codec), options, codec, this::command);
    }

    CompletableFuture<List<FlowRecord>> claimDueAsyncForWorker(ClaimDueOptions options) {
        List<Object> cmd = claimCommand("FLOW.CLAIM_DUE", options);
        return commandAsync(cmd)
                .handle(
                        (response, failure) -> {
                            if (failure != null) {
                                Throwable unwrapped = AsyncFutures.unwrap(failure);
                                if (unwrapped instanceof FerricStoreException ferricError) {
                                    throw ClaimPreference.translateHttpRefusal(
                                            options, ferricError);
                                }
                                if (unwrapped instanceof Error error) {
                                    throw error;
                                }
                                throw new FerricStoreException("FLOW.CLAIM_DUE failed", unwrapped);
                            }
                            return Resp.records(response, codec);
                        })
                .thenCompose(
                        records ->
                                OmittedPayloads.hydrateAsync(
                                        records, options, codec, this::commandAsync));
    }

    /**
     * Takes Flows that are ready in the short form: only id, partition and tokens. Faster than
     * {@link #claimDue(ClaimDueOptions)} when the id tells you what to do.
     *
     * <pre>{@code
     * List<ClaimedItem> photos = client.claimJobs(ClaimDueOptions.builder("resize-photo", "worker-1")
     *         .partitionKey("ANY")
     *         .limit(50)
     *         .build());
     * photos.forEach(photo -> System.out.println("resize " + photo.id()));
     * client.completeMany(CompleteManyOptions.builder(photos).independent(true).build());
     * }</pre>
     *
     * @param options which Flows, how many, and for how long
     * @return the Flows you hold now, without payload and type; empty when nothing was ready
     * @throws IllegalArgumentException if the options do not fit together
     */
    public List<ClaimedItem> claimJobs(ClaimDueOptions options) {
        ClaimDueOptions jobOptions = jobOnly(options);
        if (executor instanceof NativeExecutor nativeExecutor
                && NativeCompactFlowRequestCodec.isCompactClaimEligible(jobOptions)) {
            nativeExecutor.requireClaimPreference(jobOptions);
            long leaseMs = jobOptions.leaseMs() == 0 ? 30_000L : jobOptions.leaseMs();
            int limit = jobOptions.limit() == 0 ? 1 : jobOptions.limit();
            return nativeExecutor.claimJobsCompact(jobOptions, leaseMs, limit);
        }
        List<Object> cmd = claimCommand("FLOW.CLAIM_DUE", jobOptions);
        try {
            return Resp.claimedItems(command(cmd));
        } catch (FerricStoreException error) {
            throw ClaimPreference.translateHttpRefusal(jobOptions, error);
        }
    }

    /**
     * Reports finished Flows and takes the next ones, in one request where the connection can do
     * it. It saves a busy worker half of its requests.
     *
     * <p>Both halves are apart: when completing fails you may still have got new work, so look at
     * {@link CompleteAndClaimResult#claimed()} in any case. Over HTTP, and with options that one
     * request cannot hold, two requests are sent instead.
     *
     * <pre>{@code
     * ClaimDueOptions next = ClaimDueOptions.builder("resize-photo", "worker-1").limit(50).build();
     * List<ClaimedItem> photos = client.claimJobs(next);
     * while (!photos.isEmpty()) {
     *     photos.forEach(photo -> System.out.println("resize " + photo.id()));
     *     CompleteAndClaimResult round = client.completeAndClaim(CompleteAndClaimOptions.builder(next)
     *             .complete(CompleteManyOptions.builder(photos).independent(true).build())
     *             .build());
     *     photos = round.claimed();
     * }
     * }</pre>
     *
     * @param options the finished Flows and the next claim
     * @return both results, with their errors
     * @throws FlowCompleteAndClaimUnsupportedException if one request is not possible and {@link
     *     CompleteAndClaimOptions.Builder#noFallback(boolean)} is set
     */
    public CompleteAndClaimResult completeAndClaim(CompleteAndClaimOptions options) {
        return AsyncFutures.await(
                completeAndClaimAsync(options),
                error ->
                        new FerricStoreException(
                                "FLOW.COMPLETE_AND_CLAIM was interrupted while waiting", error));
    }

    /**
     * Reports finished Flows and takes the next ones without waiting. See {@link
     * #completeAndClaim(CompleteAndClaimOptions)}.
     *
     * <p>Ask for the next batch while you still work on this one:
     *
     * <pre>{@code
     * ClaimDueOptions next = ClaimDueOptions.builder("resize-photo", "worker-1").limit(50).build();
     * CompletableFuture<CompleteAndClaimResult> coming =
     *         client.completeAndClaimAsync(CompleteAndClaimOptions.builder(next).build());
     * coming.thenAccept(round -> System.out.println(round.claimed().size() + " more photos"));
     * }</pre>
     *
     * @param options the finished Flows and the next claim
     * @return a future with both results
     */
    public CompletableFuture<CompleteAndClaimResult> completeAndClaimAsync(
            CompleteAndClaimOptions options) {
        Objects.requireNonNull(options, "options");
        ClaimDueOptions claim = jobOnly(options.claim());
        validateClaimForFusedOrFallback(claim);
        CompleteManyOptions complete = options.complete();
        if (complete != null && !complete.items().isEmpty()) {
            validateCompleteItemsPartitions(complete);
        }
        if (executor instanceof NativeExecutor nativeExecutor
                && nativeExecutor.supportsCompleteAndClaim()
                && nativeExecutor.supportsPreferenceOf(claim)
                && isCompleteManyCompactEligible(complete)
                && NativeCompactFlowRequestCodec.isCompactClaimEligible(claim)) {
            long effectiveNowMs =
                    complete == null || complete.nowMs() == 0 ? nowMs() : complete.nowMs();
            long leaseMs = claim.leaseMs() == 0 ? 30_000L : claim.leaseMs();
            int limit = claim.limit() == 0 ? 1 : claim.limit();
            List<ClaimedItem> requestedItems = complete == null ? List.of() : complete.items();
            return AsyncFutures.map(
                    nativeExecutor.completeAndClaimAsync(
                            complete, effectiveNowMs, claim, leaseMs, limit),
                    decoded -> toCompleteAndClaimResult(decoded, requestedItems));
        }
        if (options.noFallback()) {
            return AsyncFutures.failed(
                    new FlowCompleteAndClaimUnsupportedException(
                            "FerricStore FLOW.COMPLETE_AND_CLAIM is unavailable for this connection"
                                    + " or options"));
        }
        return completeThenClaimAsync(complete, claim);
    }

    /**
     * Lets the server send you work as soon as it is there, instead of asking for it. It needs a
     * native connection ({@code ferric://} or {@code ferrics://}).
     *
     * <pre>{@code
     * ClaimDueOptions photos = ClaimDueOptions.builder("resize-photo", "worker-1").build();
     * try (FlowPushSubscription work = client.openPushSubscription(
     *         PushSubscriptionOptions.builder(photos).initialCredits(8).build())) {
     *     List<ClaimedItem> batch = work.nextBatch(Duration.ofSeconds(5));
     * }
     * }</pre>
     *
     * @param options which work, and how much at a time
     * @return the subscription; close it when you stop
     * @throws FlowPushUnsupportedException if the connection is HTTP, or the server cannot push
     */
    @SuppressWarnings("PMD.UseTryWithResources")
    public FlowPushSubscription openPushSubscription(PushSubscriptionOptions options) {
        Objects.requireNonNull(options, "options");
        if (!(executor instanceof NativeExecutor nativeExecutor)) {
            throw new FlowPushUnsupportedException(
                    "FLOW.PUSH.SUBSCRIBE requires a native TCP/TLS connection");
        }
        if (options.workerPool() == null) {
            FlowPushSubscription subscription = nativeExecutor.openPushSubscription(options);
            subscription.attachLoginRenewal(this, options.onLoginExpiring());
            return subscription;
        }
        if (!nativeExecutor.supportsPushDelivery()) {
            throw new FlowPushUnsupportedException(
                    "FerricStore server does not advertise flow_push_batch_v1");
        }
        nativeExecutor.requireWorkerHeartbeat();
        nativeExecutor.requireClaimPreference(options.claim());
        java.util.concurrent.atomic.AtomicReference<FlowPushSubscription> subRef =
                new java.util.concurrent.atomic.AtomicReference<>();
        WorkerPoolHeartbeat heartbeat =
                WorkerPoolHeartbeat.start(
                        this,
                        options.workerPool(),
                        options.claim().worker(),
                        assigned -> {
                            FlowPushSubscription active = subRef.get();
                            if (active != null) {
                                active.schedulePoolPartitionRotation(assigned);
                            }
                        });
        boolean opened = false;
        try {
            List<String> initialPartitions =
                    heartbeat.assignedPartitions(options.claim().preferStates());
            ClaimDueOptions initialClaim =
                    FlowPushSubscription.withPreferences(
                            options.claim(), initialPartitions, options.claim().preferStates());
            PushSubscriptionOptions effectiveOptions =
                    new PushSubscriptionOptions(
                            initialClaim,
                            options.initialCredits(),
                            options.maxBatch(),
                            options.onLoginExpiring(),
                            null);
            FlowPushSubscription subscription =
                    nativeExecutor.openPushSubscription(effectiveOptions);
            subscription.attachPoolHeartbeat(heartbeat);
            subRef.set(subscription);
            List<String> latestPartitions =
                    heartbeat.assignedPartitions(options.claim().preferStates());
            if (!latestPartitions.equals(initialPartitions)) {
                subscription.schedulePoolPartitionRotation(latestPartitions);
            }
            subscription.attachLoginRenewal(this, options.onLoginExpiring());
            opened = true;
            return subscription;
        } finally {
            if (!opened) {
                heartbeat.close();
            }
        }
    }

    /**
     * Takes only Flows whose worker has gone away, for a clean-up job of its own. {@link
     * #claimDue(ClaimDueOptions)} takes them too, so most programs do not need this.
     *
     * <pre>{@code
     * for (FlowRecord lost : client.reclaim(
     *         ClaimDueOptions.builder("encode-video", "rescuer").limit(10).build())) {
     *     System.out.println(lost.id() + " was dropped by a worker");
     * }
     * }</pre>
     *
     * @param options which Flows, how many, and for how long; one state only, not {@link
     *     ClaimDueOptions.Builder#states(List)}
     * @return the Flows you hold now; empty when no lease has ended
     * @throws IllegalArgumentException if the options do not fit together
     */
    public List<FlowRecord> reclaim(ClaimDueOptions options) {
        List<Object> cmd = reclaimCommand(options);
        return OmittedPayloads.hydrate(
                Resp.records(command(cmd), codec), options, codec, this::command);
    }

    /**
     * Takes only Flows whose worker has gone away, in the short form without payloads.
     *
     * <pre>{@code
     * List<ClaimedItem> lost = client.reclaimJobs(
     *         ClaimDueOptions.builder("encode-video", "rescuer").limit(10).build());
     * }</pre>
     *
     * @param options which Flows, how many, and for how long; one state only
     * @return the Flows you hold now; empty when no lease has ended
     * @throws IllegalArgumentException if the options do not fit together
     */
    public List<ClaimedItem> reclaimJobs(ClaimDueOptions options) {
        List<Object> cmd = reclaimCommand(jobOnly(options));
        return Resp.claimedItems(command(cmd));
    }

    /**
     * Holds a claimed Flow for longer. Call it well before the lease ends, for example after a
     * third of it. {@link QueueWorker} and {@link WorkflowWorker} renew leases for you while a
     * handler runs (unless {@code leaseRenewal(false)} is set), so you mainly need this when you
     * claim Flows yourself with {@link #claimDue(ClaimDueOptions)} or turn automatic renewal off.
     *
     * <p>Encode for as long as it takes, and say so every ten seconds:
     *
     * <pre>{@code
     * ScheduledExecutorService heartbeat = Executors.newSingleThreadScheduledExecutor();
     * for (FlowRecord video : client.claimDue(ClaimDueOptions.builder("encode-video", "gpu-1").build())) {
     *     ScheduledFuture<?> beat = heartbeat.scheduleAtFixedRate(() -> client.extendLease(
     *                     video.id(), video.leaseToken(), video.fencingToken(), 30_000, video.partitionKey()),
     *             10, 10, TimeUnit.SECONDS);
     *     try {
     *         System.out.println("encoding " + video.id());
     *     } finally {
     *         beat.cancel(false);
     *     }
     * }
     * heartbeat.shutdown();
     * }</pre>
     *
     * @param id the Flow
     * @param leaseToken the token of your claim
     * @param fencingToken the number of your claim
     * @param leaseMs how long you hold it from now, in milliseconds
     * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
     *     without one
     * @return the Flow as a {@link Map} of its fields, undecoded. Your tokens stay the same
     * @throws StaleLeaseException if you do not hold the Flow any more: stop working on it
     */
    public Object extendLease(
            String id, String leaseToken, long fencingToken, long leaseMs, String partitionKey) {
        Object response =
                command(
                        extendLeaseCommand(
                                new ClaimedItem(id, leaseToken, fencingToken, partitionKey),
                                leaseMs));
        notifyLeaseExtended(id, leaseToken, fencingToken, leaseMs);
        return response;
    }

    DurableSteps durableSteps() {
        return durableSteps;
    }

    void registerLeaseRenewal(LeaseRenewal renewal) {
        leaseRenewals.add(renewal);
    }

    void unregisterLeaseRenewal(LeaseRenewal renewal) {
        leaseRenewals.remove(renewal);
    }

    private void notifyLeaseExtended(
            String id, String leaseToken, long fencingToken, long leaseMs) {
        if (leaseRenewals.isEmpty()) {
            return;
        }
        for (LeaseRenewal renewal : leaseRenewals) {
            renewal.onExternalExtend(id, leaseToken, fencingToken, leaseMs);
        }
    }

    CompletableFuture<Object> extendLeaseAsyncForWorker(ClaimedItem claim, long leaseMs) {
        return commandAsync(extendLeaseCommand(claim, leaseMs));
    }

    private static List<Object> extendLeaseCommand(ClaimedItem claim, long leaseMs) {
        List<Object> cmd =
                args(
                        "FLOW.EXTEND_LEASE",
                        claim.id(),
                        claim.leaseToken(),
                        "FENCING",
                        claim.fencingToken(),
                        "LEASE_MS",
                        leaseMs);
        append(cmd, "PARTITION", claim.partitionKey());
        return cmd;
    }

    /**
     * Moves a Flow to its next state, where any worker can take it. Your claim ends.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "packer-1").state("paid").partitionKey("ANY").build())) {
     *     client.transition(TransitionOptions.builder(
     *                     order.id(), "running", "packed", order.leaseToken(), order.fencingToken())
     *             .partitionKey(order.partitionKey())
     *             .build());
     * }
     * }</pre>
     *
     * @param options the Flow, your tokens and the two states
     * @return {@code OK} as {@code byte[]}, or the {@link FlowRecord} when the options ask for it
     * @throws FlowWrongStateException if the Flow is not in {@code fromState}. A Flow you have
     *     claimed is {@code running}
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     * @throws FlowNotFoundException if there is no such Flow in this partition
     */
    public Object transition(TransitionOptions options) {
        Object response = command(transitionCommand(options));
        return options.returnRecord()
                ? recordOrGet(response, options.id(), options.partitionKey())
                : response;
    }

    /**
     * Ends a claimed Flow successfully. Completing it a second time with the same tokens is fine
     * and changes nothing, so you can try again when a connection broke.
     *
     * <pre>{@code
     * for (FlowRecord mail : client.claimDue(ClaimDueOptions.builder("send-email", "mailer-1").build())) {
     *     sendEmail(String.valueOf(mail.payload()));
     *     client.complete(CompleteOptions.builder(mail.id(), mail.leaseToken(), mail.fencingToken())
     *             .partitionKey(mail.partitionKey())
     *             .result("sent")
     *             .build());
     * }
     * }</pre>
     *
     * @param options the Flow, your tokens and the result
     * @return {@code OK} as {@code byte[]}, or the {@link FlowRecord} when the options ask for it
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     * @throws FlowNotFoundException if there is no such Flow in this partition
     */
    public Object complete(CompleteOptions options) {
        Object response = command(completeCommand(options));
        return options.returnRecord()
                ? recordOrGet(response, options.id(), options.partitionKey())
                : response;
    }

    /**
     * Reports a try that failed for a reason that may pass. The Flow waits a little and can then be
     * claimed again, in the state you claimed it from.
     *
     * <p>The type's {@link RetryPolicy} says how often and after which wait: 3 retries after 1, 2
     * and 4 seconds unless you change it. When they are used up, the Flow fails.
     *
     * <pre>{@code
     * for (FlowRecord mail : client.claimDue(ClaimDueOptions.builder("send-email", "mailer-1").build())) {
     *     client.retry(RetryOptions.builder(mail.id(), mail.leaseToken(), mail.fencingToken())
     *             .partitionKey(mail.partitionKey())
     *             .error("the mail server answered 503")
     *             .build());
     * }
     * }</pre>
     *
     * @param options the Flow, your tokens and the error
     * @return {@code OK} as {@code byte[]}, or the {@link FlowRecord} when the options ask for it
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     * @throws FlowNotFoundException if there is no such Flow in this partition
     * @throws UnsupportedOperationException if the options hold named values
     */
    public Object retry(RetryOptions options) {
        Object response = command(retryCommand(options));
        return options.returnRecord()
                ? recordOrGet(response, options.id(), options.partitionKey())
                : response;
    }

    /**
     * Hands a claimed Flow back because you cannot do it now, without counting a failed try: a rate
     * limit, a machine that shuts down. Releasing twice with the same tokens is fine.
     *
     * <p><strong>Give a time</strong> with {@link ReleaseOptions.Builder#runAtMs(long)} when the
     * reason lasts. Without one the Flow is ready at once, and you may get the same one again.
     *
     * <p>Needs ferricstore2 0.2.11 or newer. FerricStore (Elixir) 0.12 does not know the command.
     *
     * <pre>{@code
     * for (FlowRecord job : client.claimDue(ClaimDueOptions.builder("sync-contacts", "w1").build())) {
     *     client.release(ReleaseOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
     *             .partitionKey(job.partitionKey())
     *             .reason("rate limited")
     *             .runAtMs(System.currentTimeMillis() + 30_000)
     *             .build());
     * }
     * }</pre>
     *
     * @param options the Flow, your tokens, the reason and the time
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     * @throws FlowNotFoundException if there is no such Flow in this partition
     * @throws NativeServerException if the server does not know the command
     */
    public void release(ReleaseOptions options) {
        command(releaseCommand(options));
    }

    /**
     * Ends a claimed Flow as failed, because another try would not help.
     *
     * <pre>{@code
     * for (FlowRecord photo : client.claimDue(ClaimDueOptions.builder("resize-photo", "w1").build())) {
     *     client.fail(FailOptions.builder(photo.id(), photo.leaseToken(), photo.fencingToken())
     *             .partitionKey(photo.partitionKey())
     *             .error("the file is not an image")
     *             .build());
     * }
     * }</pre>
     *
     * @param options the Flow, your tokens and the error
     * @return {@code OK} as {@code byte[]}, or the {@link FlowRecord} when the options ask for it
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     * @throws FlowNotFoundException if there is no such Flow in this partition
     */
    public Object fail(FailOptions options) {
        Object response = command(failCommand(options));
        return options.returnRecord()
                ? recordOrGet(response, options.id(), options.partitionKey())
                : response;
    }

    CompletableFuture<Object> transitionAsyncForWorker(TransitionOptions options) {
        return commandAsync(transitionCommand(options));
    }

    private List<Object> transitionCommand(TransitionOptions options) {
        Long now = given(options.nowMs());
        Long runAt = options.runAtMs() == 0 ? now : given(options.runAtMs());
        List<Object> cmd =
                args(
                        "FLOW.TRANSITION",
                        options.id(),
                        options.fromState(),
                        options.toState(),
                        "LEASE_TOKEN",
                        options.leaseToken(),
                        "FENCING",
                        options.fencingToken());
        append(cmd, "NOW", now);
        append(cmd, "PARTITION", options.partitionKey());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "RUN_AT", runAt);
        append(cmd, "PRIORITY", options.priority());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        return cmd;
    }

    CompletableFuture<Object> completeAsyncForWorker(CompleteOptions options) {
        return commandAsync(completeCommand(options));
    }

    private List<Object> completeCommand(CompleteOptions options) {
        List<Object> cmd =
                args(
                        "FLOW.COMPLETE",
                        options.id(),
                        options.leaseToken(),
                        "FENCING",
                        options.fencingToken());
        append(cmd, "NOW", given(options.nowMs()));
        append(cmd, "PARTITION", options.partitionKey());
        appendEncoded(cmd, "RESULT", codec, options.result());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "TTL", options.ttlMs());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        return cmd;
    }

    CompletableFuture<Object> retryAsyncForWorker(RetryOptions options) {
        return commandAsync(retryCommand(options));
    }

    private List<Object> retryCommand(RetryOptions options) {
        requireRetryNamedValuesUnsupported(
                "FLOW.RETRY", options.values(), options.valueRefs(), options.mutationFields());
        List<Object> cmd =
                args(
                        "FLOW.RETRY",
                        options.id(),
                        options.leaseToken(),
                        "FENCING",
                        options.fencingToken());
        append(cmd, "NOW", given(options.nowMs()));
        append(cmd, "PARTITION", options.partitionKey());
        appendEncoded(cmd, "ERROR", codec, options.error());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "RUN_AT", options.runAtMs() == 0 ? null : options.runAtMs());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        return cmd;
    }

    CompletableFuture<Object> releaseAsyncForWorker(ReleaseOptions options) {
        return commandAsync(releaseCommand(options));
    }

    private static List<Object> releaseCommand(ReleaseOptions options) {
        List<Object> cmd =
                args(
                        "FLOW.RELEASE",
                        options.id(),
                        options.leaseToken(),
                        "FENCING",
                        options.fencingToken());
        append(cmd, "NOW", given(options.nowMs()));
        append(cmd, "PARTITION", options.partitionKey());
        append(cmd, "RUN_AT", options.runAtMs() == 0 ? null : options.runAtMs());
        append(cmd, "REASON", options.reason());
        return cmd;
    }

    CompletableFuture<Object> failAsyncForWorker(FailOptions options) {
        return commandAsync(failCommand(options));
    }

    private List<Object> failCommand(FailOptions options) {
        List<Object> cmd =
                args(
                        "FLOW.FAIL",
                        options.id(),
                        options.leaseToken(),
                        "FENCING",
                        options.fencingToken());
        append(cmd, "NOW", given(options.nowMs()));
        append(cmd, "PARTITION", options.partitionKey());
        appendEncoded(cmd, "ERROR", codec, options.error());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "TTL", options.ttlMs());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        return cmd;
    }

    /**
     * Ends a Flow because nobody wants it any more. You need not hold it.
     *
     * <pre>{@code
     * FlowRecord order = client.get("order-1001", "customer-7");
     * if (order != null) {
     *     client.cancel(CancelOptions.builder(order.id(), order.fencingToken())
     *             .leaseToken(order.leaseToken())
     *             .partitionKey(order.partitionKey())
     *             .reason("the customer changed their mind")
     *             .build());
     * }
     * }</pre>
     *
     * @param options the Flow, its fencing token and the reason
     * @return {@code OK} as {@code byte[]}, or the {@link FlowRecord} when the options ask for it
     * @throws StaleLeaseException if a worker holds the Flow and you did not give its present lease
     *     token
     * @throws FlowWrongStateException if the Flow is not in a state that allows this
     * @throws FlowNotFoundException if there is no such Flow in this partition
     */
    public Object cancel(CancelOptions options) {
        List<Object> cmd = args("FLOW.CANCEL", options.id(), "FENCING", options.fencingToken());
        append(cmd, "NOW", given(options.nowMs()));
        append(cmd, "LEASE_TOKEN", options.leaseToken());
        append(cmd, "PARTITION", options.partitionKey());
        appendEncoded(cmd, "REASON", codec, options.reason());
        append(cmd, "TTL", options.ttlMs());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        Object response = command(cmd);
        return options.returnRecord()
                ? recordOrGet(response, options.id(), options.partitionKey())
                : response;
    }

    /**
     * Ends many claimed Flows successfully with one request.
     *
     * <p>With {@code independent} each Flow counts for itself. Without it one lost claim refuses
     * all Flows of its partition, and this method throws or answers with a list; only ferricstore2
     * 0.2.13 still completes the others when you use the native protocol.
     *
     * <pre>{@code
     * List<ClaimedItem> photos = client.claimJobs(
     *         ClaimDueOptions.builder("resize-photo", "worker-1").limit(100).build());
     * Object answer = client.completeMany(
     *         CompleteManyOptions.builder(photos).independent(true).build());
     * }</pre>
     *
     * @param options the Flows with their tokens, and the result
     * @return {@code OK} as {@code byte[]} when all went well. Otherwise, and always with {@code
     *     independent}, a list with one entry for each Flow in the same order: {@code ok}, or a
     *     list of {@code error} and the reason. An empty list when there was nothing to send
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     */
    public Object completeMany(CompleteManyOptions options) {
        if (options.items().isEmpty()) {
            return List.of();
        }
        return Resp.batch(command(completeManyCommand(options)), codec);
    }

    /**
     * Moves many Flows to another state with one request.
     *
     * <pre>{@code
     * List<FencedItem> photos = client.claimJobs(
     *                 ClaimDueOptions.builder("resize-photo", "worker-1").limit(100).build())
     *         .stream()
     *         .map(photo -> new FencedItem(
     *                 photo.id(), photo.fencingToken(), photo.leaseToken(), photo.partitionKey()))
     *         .toList();
     * client.transitionMany(
     *         TransitionManyOptions.builder("running", "resized", photos).independent(true).build());
     * }</pre>
     *
     * @param options the Flows with their tokens, and the two states
     * @return {@code OK} as {@code byte[]} when all went well. Otherwise, and always with {@code
     *     independent}, a list with one entry for each Flow in the same order: {@code ok}, or a
     *     list of {@code error} and the reason. An empty list when there was nothing to send
     * @throws FlowWrongStateException if a Flow is not in {@code fromState} and the Flows were not
     *     decided one by one
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     */
    public Object transitionMany(TransitionManyOptions options) {
        if (options.items().isEmpty()) {
            return List.of();
        }
        List<Object> cmd =
                args(
                        "FLOW.TRANSITION_MANY",
                        options.partitionKey() == null ? "MIXED" : options.partitionKey(),
                        options.fromState(),
                        options.toState());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "RUN_AT", options.runAtMs() == 0 ? null : options.runAtMs());
        append(cmd, "PRIORITY", options.priority());
        append(cmd, "NOW", batchTime(options.nowMs()));
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        if (options.returnOkOnSuccess()) {
            append(cmd, "RETURN", "OK_ON_SUCCESS");
        }
        appendFencedItems(cmd, options.partitionKey(), options.items(), true);
        return Resp.batch(command(cmd), codec);
    }

    /**
     * Reports a failed try for many claimed Flows with one request.
     *
     * <pre>{@code
     * List<ClaimedItem> mails = client.claimJobs(
     *         ClaimDueOptions.builder("send-email", "mailer-1").limit(100).build());
     * client.retryMany(RetryManyOptions.builder(mails)
     *         .error("the mail server is down")
     *         .independent(true)
     *         .build());
     * }</pre>
     *
     * @param options the Flows with their tokens, and the error
     * @return {@code OK} as {@code byte[]} when all went well. Otherwise, and always with {@code
     *     independent}, a list with one entry for each Flow in the same order: {@code ok}, or a
     *     list of {@code error} and the reason. An empty list when there was nothing to send
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     * @throws UnsupportedOperationException if the options hold named values
     */
    public Object retryMany(RetryManyOptions options) {
        if (options.items().isEmpty()) {
            return List.of();
        }
        requireRetryNamedValuesUnsupported(
                "FLOW.RETRY_MANY", options.values(), options.valueRefs(), options.mutationFields());
        List<Object> cmd =
                args(
                        "FLOW.RETRY_MANY",
                        options.partitionKey() == null ? "MIXED" : options.partitionKey());
        appendEncoded(cmd, "ERROR", codec, options.error());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "RUN_AT", options.runAtMs() == 0 ? null : options.runAtMs());
        append(cmd, "NOW", batchTime(options.nowMs()));
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        appendClaimedItems(cmd, options.partitionKey(), options.items());
        return Resp.batch(command(cmd), codec);
    }

    /**
     * Hands many claimed Flows back without counting a failed try, for example when your program
     * stops. Without {@code independent} the server takes all of them or none.
     *
     * <p>Needs ferricstore2 0.2.11 or newer. FerricStore (Elixir) 0.12 does not know the command.
     *
     * <pre>{@code
     * List<ClaimedItem> notStarted = client.claimJobs(
     *         ClaimDueOptions.builder("encode-video", "gpu-1").limit(5).build());
     * ReleaseManyResult back = client.releaseMany(ReleaseManyOptions.builder(notStarted)
     *         .reason("shutting down")
     *         .independent(true)
     *         .build());
     * }</pre>
     *
     * @param options the Flows with their tokens, the reason and the time
     * @return how many were handed back, and which were refused
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     * @throws NativeServerException if the server does not know the command
     */
    public ReleaseManyResult releaseMany(ReleaseManyOptions options) {
        if (options.items().isEmpty()) {
            return new ReleaseManyResult(0, List.of());
        }
        List<Object> cmd =
                args(
                        "FLOW.RELEASE_MANY",
                        options.partitionKey() == null ? "MIXED" : options.partitionKey());
        append(cmd, "RUN_AT", options.runAtMs() == 0 ? null : options.runAtMs());
        append(cmd, "REASON", options.reason());
        append(cmd, "NOW", given(options.nowMs()));
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendClaimedItems(cmd, options.partitionKey(), options.items());
        return FlowReleases.parse(command(cmd), options.items());
    }

    /**
     * Ends many claimed Flows as failed with one request.
     *
     * <pre>{@code
     * List<ClaimedItem> scans = client.claimJobs(
     *         ClaimDueOptions.builder("scan-page", "scanner-1").limit(20).build());
     * client.failMany(FailManyOptions.builder(scans)
     *         .error("the document is encrypted")
     *         .independent(true)
     *         .build());
     * }</pre>
     *
     * @param options the Flows with their tokens, and the error
     * @return {@code OK} as {@code byte[]} when all went well. Otherwise, and always with {@code
     *     independent}, a list with one entry for each Flow in the same order: {@code ok}, or a
     *     list of {@code error} and the reason. An empty list when there was nothing to send
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     */
    public Object failMany(FailManyOptions options) {
        if (options.items().isEmpty()) {
            return List.of();
        }
        List<Object> cmd =
                args(
                        "FLOW.FAIL_MANY",
                        options.partitionKey() == null ? "MIXED" : options.partitionKey());
        appendEncoded(cmd, "ERROR", codec, options.error());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "TTL", options.ttlMs());
        append(cmd, "NOW", batchTime(options.nowMs()));
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        appendClaimedItems(cmd, options.partitionKey(), options.items());
        return Resp.batch(command(cmd), codec);
    }

    /**
     * Ends many Flows that nobody wants any more with one request. Flows that a worker holds are
     * refused; end those with {@link #cancel(CancelOptions)}.
     *
     * <pre>{@code
     * client.cancelMany(CancelManyOptions.builder(List.of(
     *                 new FencedItem("promo-ann", 0, "april-sale"),
     *                 new FencedItem("promo-bob", 0, "april-sale")))
     *         .reason("the sale is over")
     *         .independent(true)
     *         .build());
     * }</pre>
     *
     * @param options the Flows with their fencing tokens, and the reason
     * @return {@code OK} as {@code byte[]} when all went well. Otherwise, and always with {@code
     *     independent}, a list with one entry for each Flow in the same order: {@code ok}, or a
     *     list of {@code error} and the reason. An empty list when there was nothing to send
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     */
    public Object cancelMany(CancelManyOptions options) {
        if (options.items().isEmpty()) {
            return List.of();
        }
        List<Object> cmd =
                args(
                        "FLOW.CANCEL_MANY",
                        options.partitionKey() == null ? "MIXED" : options.partitionKey());
        appendEncoded(cmd, "REASON", codec, options.reason());
        append(cmd, "TTL", options.ttlMs());
        append(cmd, "NOW", batchTime(options.nowMs()));
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        appendFencedItems(cmd, options.partitionKey(), options.items(), false);
        return Resp.batch(command(cmd), codec);
    }

    /**
     * Reads one Flow: where it is, who holds it, how often it was tried. It does not bring the
     * payload, the result and the error; {@link #valueMGet(List)} reads them by their references.
     *
     * <pre>{@code
     * FlowRecord order = client.get("order-1001", "customer-7");
     * System.out.println(order == null ? "no such order" : "the order is " + order.state());
     * }</pre>
     *
     * @param id the Flow
     * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
     *     without one. With a wrong or missing one the Flow is not found
     * @return the Flow, or {@code null} when there is none in this partition
     */
    public FlowRecord get(String id, String partitionKey) {
        List<Object> cmd = args("FLOW.GET", id);
        append(cmd, "PARTITION", partitionKey);
        return Resp.optionalRecord(command(cmd), codec);
    }

    /**
     * Lists Flows of a type in one state, the one that changed longest ago first. The records come
     * without lease tokens and payloads. Read one with {@link #get(String, String)}, or its payload
     * with {@link #valueMGet(List)}.
     *
     * <p>For other filters, an order of your own and more than 100, use {@link #flowQuery(String,
     * Map)}. FerricStore lists a change up to a second later.
     *
     * <p>Which orders of this customer wait to be packed?
     *
     * <pre>{@code
     * for (FlowRecord order : client.list("ship-order", "paid", "customer-7", 20)) {
     *     System.out.println(order.id());
     * }
     * }</pre>
     *
     * @param type the kind of work
     * @param state the state; {@code null} means {@code queued}. Flows that a worker holds are
     *     {@code running}
     * @param partitionKey the partition to look in; it is required. The server looks through one
     *     partition at a time
     * @param count how many at most, 1 to 100; 0 means 100
     * @return the Flows; empty when there are none
     * @throws IllegalArgumentException if a name or the partition key is blank, or the count is out
     *     of range
     * @throws FlowQueryException if the server refuses the query
     */
    public List<FlowRecord> list(String type, String state, String partitionKey, int count) {
        return queryRecords(FlowQueries.list(type, state, partitionKey, count));
    }

    /**
     * Puts a Flow that has ended back to an earlier event of its history, so its work is done again
     * from there: after you fixed the bug that made it fail.
     *
     * <p>Run a failed order again from its beginning:
     *
     * <pre>{@code
     * List<Object> events = client.history("order-1001", "customer-7", 100);
     * String created = new String((byte[]) ((List<?>) events.get(0)).get(0), StandardCharsets.UTF_8);
     * client.rewind("order-1001", created, "customer-7", "failed", null, "fixed the address", null, false);
     * }</pre>
     *
     * @param id the Flow
     * @param toEvent the id of the event to go back to; the Flow gets the state and the payload it
     *     had then
     * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
     *     without one
     * @param expectState only if the Flow is in this state now; {@code null} for any
     * @param runAtMs not to be claimed before this time, in milliseconds since 1970; {@code null}
     *     means now
     * @param reason why, kept in the history; {@code null} for none
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @param returnRecord {@code true} to get the {@link FlowRecord} back
     * @return {@code OK} as {@code byte[]}, or the {@link FlowRecord}
     * @throws FlowNotFoundException if there is no such Flow in this partition
     * @throws FlowWrongStateException if it is not in {@code expectState}
     * @throws NativeServerException if a worker holds the Flow, or it has a parent or children
     */
    public Object rewind(
            String id,
            String toEvent,
            String partitionKey,
            String expectState,
            Long runAtMs,
            String reason,
            Long nowMs,
            boolean returnRecord) {
        List<Object> cmd = args("FLOW.REWIND", id, "TO_EVENT", toEvent);
        append(cmd, "NOW", nowMs);
        append(cmd, "PARTITION", partitionKey);
        append(cmd, "EXPECT_STATE", expectState);
        append(cmd, "RUN_AT", runAtMs);
        appendEncoded(cmd, "REASON", codec, reason);
        Object response = command(cmd);
        if (!returnRecord) {
            return response;
        }
        FlowRecord record = get(id, partitionKey);
        if (record == null) {
            throw new FerricStoreException(
                    "FLOW command succeeded but record " + id + " was not found");
        }
        return record;
    }

    /**
     * Lists Flows of a type that have ended, the one that ended first comes first. The records come
     * without lease tokens and payloads. Read one with {@link #get(String, String)}, or its payload
     * with {@link #valueMGet(List)}.
     *
     * <pre>{@code
     * int done = client.terminals("ship-order", "completed", "customer-7", 100).size();
     * }</pre>
     *
     * @param type the kind of work
     * @param state {@code completed}, {@code failed} or {@code cancelled}; {@code null} or {@code
     *     any} for all three
     * @param partitionKey the partition to look in; it is required. The server looks through one
     *     partition at a time
     * @param count how many at most, 1 to 100; 0 means 100
     * @return the Flows; empty when there are none
     * @throws IllegalArgumentException if a name or the partition key is blank, or the count is out
     *     of range
     * @throws FlowQueryException if the server refuses the query
     */
    public List<FlowRecord> terminals(String type, String state, String partitionKey, int count) {
        return queryRecords(FlowQueries.terminals(type, state, partitionKey, count));
    }

    /**
     * Lists Flows of a type that have failed for good, the one that failed first comes first. The
     * records come without lease tokens and payloads. Read one with {@link #get(String, String)},
     * or its payload with {@link #valueMGet(List)}.
     *
     * <pre>{@code
     * for (FlowRecord order : client.failures("ship-order", "customer-7", 20)) {
     *     if (order.raw().get("error_ref") instanceof byte[] error) {
     *         System.out.println(order.id() + ": " + client.valueMGet(
     *                 List.of(new String(error, StandardCharsets.UTF_8))).get(0));
     *     }
     * }
     * }</pre>
     *
     * @param type the kind of work
     * @param partitionKey the partition to look in; it is required. The server looks through one
     *     partition at a time
     * @param count how many at most, 1 to 100; 0 means 100
     * @return the Flows; empty when there are none
     * @throws IllegalArgumentException if a name or the partition key is blank, or the count is out
     *     of range
     * @throws FlowQueryException if the server refuses the query
     */
    public List<FlowRecord> failures(String type, String partitionKey, int count) {
        return queryRecords(FlowQueries.failures(type, partitionKey, count));
    }

    /**
     * Lists the children of a Flow, the one that changed last first. The records come without lease
     * tokens and payloads. Read one with {@link #get(String, String)}, or its payload with {@link
     * #valueMGet(List)}. Their results come at once with {@link #childResults(String, String,
     * String)}.
     *
     * <pre>{@code
     * for (FlowRecord parcel : client.byParent("order-1001", "customer-7", 20)) {
     *     System.out.println(parcel.id() + " is " + parcel.state());
     * }
     * }</pre>
     *
     * @param parentFlowId the Flow that started them
     * @param partitionKey the partition to look in; it is required. The server looks through one
     *     partition at a time
     * @param count how many at most, 1 to 100; 0 means 100
     * @return the children; empty when there are none
     * @throws IllegalArgumentException if a name or the partition key is blank, or the count is out
     *     of range
     * @throws FlowQueryException if the server refuses the query
     */
    public List<FlowRecord> byParent(String parentFlowId, String partitionKey, int count) {
        return queryRecords(
                FlowQueries.lineage("parent_flow_id", parentFlowId, partitionKey, count, "DESC"));
    }

    /**
     * Lists a whole family: the first Flow, its children, their children and so on. The records
     * come without lease tokens and payloads. Read one with {@link #get(String, String)}, or its
     * payload with {@link #valueMGet(List)}.
     *
     * <pre>{@code
     * int family = client.byRoot("order-1001", "customer-7", 100).size();
     * }</pre>
     *
     * @param rootFlowId the Flow it all started with
     * @param partitionKey the partition to look in; it is required. The server looks through one
     *     partition at a time
     * @param count how many at most, 1 to 100; 0 means 100
     * @return the Flows, the one that changed longest ago first; empty when there are none
     * @throws IllegalArgumentException if a name or the partition key is blank, or the count is out
     *     of range
     * @throws FlowQueryException if the server refuses the query
     */
    public List<FlowRecord> byRoot(String rootFlowId, String partitionKey, int count) {
        return queryRecords(
                FlowQueries.lineage("root_flow_id", rootFlowId, partitionKey, count, "ASC"));
    }

    /**
     * Lists the Flows that carry an id of yours, such as the number of the web request that made
     * them. The records come without lease tokens and payloads. Read one with {@link #get(String,
     * String)}, or its payload with {@link #valueMGet(List)}.
     *
     * <pre>{@code
     * for (FlowRecord work : client.byCorrelation("request-4711", "customer-7", 50)) {
     *     System.out.println(work.type() + " " + work.id() + " is " + work.state());
     * }
     * }</pre>
     *
     * @param correlationId the id you gave with {@link CreateOptions.Builder#correlationId(String)}
     * @param partitionKey the partition to look in; it is required. The server looks through one
     *     partition at a time
     * @param count how many at most, 1 to 100; 0 means 100
     * @return the Flows, the one that changed last first; empty when there are none
     * @throws IllegalArgumentException if a name or the partition key is blank, or the count is out
     *     of range
     * @throws FlowQueryException if the server refuses the query
     */
    public List<FlowRecord> byCorrelation(String correlationId, String partitionKey, int count) {
        return queryRecords(
                FlowQueries.lineage("correlation_id", correlationId, partitionKey, count, "DESC"));
    }

    /**
     * Lists Flows whose worker holds them although the lease has ended: a crash, or a lease that is
     * too short. They are taken over by themselves as long as some worker claims, so a list that
     * stays full means that no worker is running. The records come without lease tokens and
     * payloads. Read one with {@link #get(String, String)}, or its payload with {@link
     * #valueMGet(List)}.
     *
     * <p>An alarm for videos that nobody has taken over for a minute:
     *
     * <pre>{@code
     * List<FlowRecord> stuck = client.stuck("encode-video", "studio", 20, 60_000L, null);
     * if (!stuck.isEmpty()) {
     *     System.err.println(stuck.size() + " videos are stuck, is a worker running?");
     * }
     * }</pre>
     *
     * @param type the kind of work
     * @param partitionKey the partition to look in; it is required. The server looks through one
     *     partition at a time
     * @param count how many at most, 1 to 100; 0 means 100
     * @param olderThanMs only leases that ended at least this long ago, in milliseconds; {@code
     *     null} means 0
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of this
     *     machine
     * @return the Flows, the longest stuck first; empty when there are none
     * @throws IllegalArgumentException if a name or the partition key is blank, or the count is out
     *     of range
     * @throws FlowQueryException if the server refuses the query
     */
    public List<FlowRecord> stuck(
            String type, String partitionKey, int count, Long olderThanMs, Long nowMs) {
        long effectiveNow = nowMs == null ? nowMs() : nowMs;
        long effectiveAge = olderThanMs == null ? 0L : olderThanMs;
        return queryRecords(
                FlowQueries.stuck(type, partitionKey, count, effectiveAge, effectiveNow));
    }

    /**
     * Reads what happened to a Flow: when it was created, claimed, retried, and by whom. Look here
     * first when a Flow did not do what you expect.
     *
     * <pre>{@code
     * for (Object entry : client.history("order-1001", "customer-7", 20)) {
     *     List<?> event = (List<?>) entry;
     *     Map<?, ?> fields = (Map<?, ?>) event.get(1);
     *     System.out.println(new String((byte[]) event.get(0), StandardCharsets.UTF_8) + " "
     *             + new String((byte[]) fields.get("event"), StandardCharsets.UTF_8));
     * }
     * }</pre>
     *
     * @param id the Flow
     * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
     *     without one
     * @param count how many events at most, 1 to 10,000; when there are more you get the newest
     * @return the events, oldest first. Each is a list of its id and a {@link Map} of fields;
     *     <strong>all of it is text in undecoded {@code byte[]}</strong>, numbers too. Empty when
     *     there is no such Flow in this partition
     * @throws IllegalArgumentException if the count is not positive
     */
    public List<Object> history(String id, String partitionKey, int count) {
        return history(
                id, HistoryOptions.builder().partitionKey(partitionKey).count(count).build());
    }

    /**
     * Reads a part of what happened to a Flow, for example only its failed tries, with their
     * errors.
     *
     * <pre>{@code
     * List<Object> tries = client.history("order-1001", HistoryOptions.builder()
     *         .partitionKey("customer-7")
     *         .event("retry")
     *         .values(true)
     *         .build());
     * System.out.println(tries.size() + " tries failed");
     * }</pre>
     *
     * @param id the Flow
     * @param options which events
     * @return the events, each a list of its id and a {@link Map} of fields, all of it text in
     *     undecoded {@code byte[]}. Empty when there is no such Flow in this partition, or no such
     *     event
     */
    public List<Object> history(String id, HistoryOptions options) {
        FlowValidation.requireText(id, "flow id");
        List<Object> cmd = args("FLOW.HISTORY", id, "COUNT", options.count());
        append(cmd, "PARTITION", options.partitionKey());
        append(cmd, "FROM_EVENT", options.fromEvent());
        append(cmd, "TO_EVENT", options.toEvent());
        append(cmd, "FROM_MS", options.fromMs());
        append(cmd, "TO_MS", options.toMs());
        append(cmd, "FROM_VERSION", options.fromVersion());
        append(cmd, "TO_VERSION", options.toVersion());
        appendBool(cmd, "REV", options.reverse());
        append(cmd, "EVENT", options.event());
        append(cmd, "WORKER", options.worker());
        appendBool(cmd, "INCLUDE_COLD", options.includeCold());
        appendBool(cmd, "CONSISTENT_PROJECTION", options.consistentProjection());
        appendBool(cmd, "VALUES", options.values());
        append(cmd, "PAYLOAD_MAX_BYTES", options.payloadMaxBytes());
        return Resp.list(command(cmd));
    }

    /**
     * Counts the Flows of a queue: how many wait, run, and have ended. It counts only Flows that
     * were created without a partition, and only the built-in states. For a state of your own, such
     * as {@code paid}, or for a partition, use {@link FlowInsights#stats(String,
     * FlowInsights.StatsOptions)}.
     *
     * <pre>{@code
     * Map<String, Object> mails = client.flowInfo("send-email");
     * System.out.println(mails.get("queued") + " wait, " + mails.get("failed") + " failed");
     * }</pre>
     *
     * @param type the kind of work
     * @return {@code queued}, {@code running}, {@code completed}, {@code failed}, {@code cancelled}
     *     and {@code inflight}, each a {@link Long}, and {@code type}
     */
    public Map<String, Object> flowInfo(String type) {
        return Resp.parseKv(command("FLOW.INFO", type));
    }

    /**
     * Cannot start children: a parent must say to which state it goes afterwards, and only {@link
     * #spawnChildren(SpawnChildrenOptions)} can say that. Use that one:
     *
     * <pre>{@code
     * client.spawnChildren(SpawnChildrenOptions.builder(
     *                 "order-1001", List.of(new ChildSpec("order-1001-rome", "pack-parcel", "lamp")))
     *         .partitionKey("customer-7")
     *         .fencingToken(0)
     *         .waitState("packing")
     *         .success("packed")
     *         .failure("needs-help")
     *         .build());
     * }</pre>
     *
     * @param parentFlowId the Flow that starts the children
     * @param children the children
     * @param partitionKey the parent's partition
     * @param leaseToken the token of your claim of the parent; {@code null} when nobody holds it
     * @param fencingToken the parent's fencing token
     * @return nothing, as it always throws
     * @throws FerricStoreException always, as the server misses the parent's next state
     * @deprecated use {@link #spawnChildren(SpawnChildrenOptions)}
     */
    @Deprecated(since = "0.10.0")
    public Object spawnChildren(
            String parentFlowId,
            List<ChildSpec> children,
            String partitionKey,
            String leaseToken,
            Long fencingToken) {
        SpawnChildrenOptions.Builder builder =
                SpawnChildrenOptions.builder(parentFlowId, children)
                        .partitionKey(partitionKey)
                        .leaseToken(leaseToken);
        if (fencingToken != null) {
            builder.fencingToken(fencingToken);
        }
        return spawnChildren(builder.build());
    }

    /**
     * Starts children of a Flow and lets the Flow wait for them, in one step: all of it happens or
     * nothing. The parent goes on by itself when the last child has ended.
     *
     * <p>In a {@link WorkflowHandler}, return {@link Outcomes#waitForChildren(List, String, String,
     * String)} instead.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     client.spawnChildren(SpawnChildrenOptions.builder(order.id(), List.of(
     *                     new ChildSpec(order.id() + "-rome", "pack-parcel", "lamp"),
     *                     new ChildSpec(order.id() + "-oslo", "pack-parcel", "chair")))
     *             .partitionKey(order.partitionKey())
     *             .leaseToken(order.leaseToken())
     *             .fencingToken(order.fencingToken())
     *             .waitState("packing")
     *             .success("packed")
     *             .failure("needs-help")
     *             .build());
     * }
     * }</pre>
     *
     * @param options the parent, the children, and what the parent does afterwards
     * @return {@code OK} as {@code byte[]}
     * @throws FlowAlreadyExistsException if the id of a child is taken
     * @throws NativeServerException if something required is missing, a child is in a partition
     *     that is kept elsewhere ({@code CROSSSLOT}), or the parent has a group with this name
     *     already
     * @throws IllegalArgumentException if only some of the children name a partition
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     */
    public Object spawnChildren(SpawnChildrenOptions options) {
        return command(spawnChildrenCommand(options));
    }

    CompletableFuture<Object> spawnChildrenAsyncForWorker(SpawnChildrenOptions options) {
        return commandAsync(spawnChildrenCommand(options));
    }

    /**
     * Reads how far the children of a Flow are, with the result or error of each.
     *
     * <pre>{@code
     * ChildGroupResults parcels = client.childResults("order-1001", "customer-7", null);
     * if (parcels != null) {
     *     parcels.children().forEach(parcel ->
     *             System.out.println(parcel.id() + ": " + parcel.status() + " " + parcel.result()));
     * }
     * }</pre>
     *
     * @param parentFlowId the Flow that started the children
     * @param partitionKey the parent's partition; {@code null} for a Flow created without one
     * @param groupId the name of the group; {@code null} means {@code default}
     * @return the group, or {@code null} when there is no such Flow or group
     */
    public ChildGroupResults childResults(
            String parentFlowId, String partitionKey, String groupId) {
        return childResults(parentFlowId, partitionKey, groupId, null);
    }

    /**
     * Reads how far the children of a Flow are, but leaves out large results.
     *
     * <pre>{@code
     * ChildGroupResults parcels = client.childResults("order-1001", "customer-7", null, 10_000L);
     * }</pre>
     *
     * @param parentFlowId the Flow that started the children
     * @param partitionKey the parent's partition; {@code null} for a Flow created without one
     * @param groupId the name of the group; {@code null} means {@code default}
     * @param maxBytes the largest result or error to bring; {@code null} for no limit. One that is
     *     larger comes as a map with {@code ref}, {@code value_size} and {@code value_omitted}
     * @return the group, or {@code null} when there is no such Flow or group
     */
    public ChildGroupResults childResults(
            String parentFlowId, String partitionKey, String groupId, Long maxBytes) {
        List<Object> cmd = args("FLOW.GET", parentFlowId);
        append(cmd, "PARTITION", partitionKey);
        Object parent = command(cmd);
        return ChildGroupReader.read(this, parent, groupId == null ? "default" : groupId, maxBytes);
    }

    private List<Object> spawnChildrenCommand(SpawnChildrenOptions options) {
        String failure = options.failure();
        if (failure == null && "none".equals(options.waitMode())) {
            failure = options.success(); // the server wants both, though nothing is waited for
        }
        List<Object> cmd =
                args(
                        "FLOW.SPAWN_CHILDREN",
                        options.parentFlowId(),
                        "GROUP",
                        options.groupId(),
                        "WAIT",
                        options.waitMode());
        append(cmd, "NOW", given(options.nowMs()));
        append(cmd, "PARTITION", options.partitionKey());
        append(cmd, "LEASE_TOKEN", options.leaseToken());
        append(cmd, "FENCING", options.fencingToken());
        append(cmd, "WAIT_STATE", options.waitState());
        append(cmd, "SUCCESS", options.success());
        append(cmd, "FAILURE", failure);
        append(cmd, "FROM_STATE", options.fromState());
        append(cmd, "ON_CHILD_FAILED", options.onChildFailed());
        append(cmd, "ON_PARENT_CLOSED", options.onParentClosed());
        FlowMaxActive.append(cmd, options.maxActiveMs());
        boolean mixed =
                options.children().stream()
                        .anyMatch(
                                child ->
                                        child.partitionKey() != null
                                                && !child.partitionKey().isEmpty());
        boolean extended =
                options.children().stream()
                        .anyMatch(
                                child -> !child.values().isEmpty() || !child.valueRefs().isEmpty());
        if (mixed
                && options.children().stream()
                        .anyMatch(
                                child ->
                                        child.partitionKey() == null
                                                || child.partitionKey().isEmpty())) {
            throw new IllegalArgumentException("mixed spawnChildren items require partition key");
        }
        boolean mapped =
                mixed || options.children().stream().anyMatch(child -> child.maxActiveMs() != null);
        if (mapped) {
            cmd.add("ITEMS_MAPS");
            cmd.add(options.children().size());
            for (ChildSpec child : options.children()) {
                cmd.add(childItemMap(child, options));
            }
        } else if (extended) {
            cmd.add("ITEMS_EXT");
            cmd.add(options.children().size());
            for (ChildSpec child : options.children()) {
                cmd.add(child.id());
                cmd.add(child.partitionKey() == null ? "-" : child.partitionKey());
                cmd.add(child.type());
                cmd.add(Encoded.of(codec, child.payload()));
                appendNamedCounts(
                        cmd,
                        mergeValues(options.values(), child.values()),
                        mergeRefs(options.valueRefs(), child.valueRefs()));
            }
        } else {
            appendNamedValues(cmd, codec, options.values(), options.valueRefs());
            cmd.add("ITEMS");
            for (ChildSpec child : options.children()) {
                cmd.add(child.id());
                cmd.add(child.type());
                cmd.add(Encoded.of(codec, child.payload()));
            }
        }
        return cmd;
    }

    /**
     * Sets the rules for a kind of work: how often to retry, how long to keep finished Flows, which
     * attributes to search by. Do it once when your program starts. Setting the same rules again
     * changes nothing.
     *
     * <p>Mails are worth ten tries, up to an hour apart:
     *
     * <pre>{@code
     * client.installPolicy("send-email", FlowPolicyOptions.builder()
     *         .retry(new RetryPolicy(10, "exponential", 1_000L, 3_600_000L, 20, "failed"))
     *         .build());
     * }</pre>
     *
     * @param type the kind of work
     * @param options the rules; rules that you do not name stay as they are
     * @return the rules as they are now, as a {@link Map}. Text in the answer is undecoded {@code
     *     byte[]}.
     * @throws NativeServerException if a rule is out of range, or {@link
     *     FlowPolicyOptions.Builder#expectedGeneration(long)} does not fit
     */
    public Object installPolicy(String type, FlowPolicyOptions options) {
        if (options.archivePresent()) {
            requireFlowArchive();
        }
        List<Object> cmd = args("FLOW.POLICY.SET", type);
        append(cmd, "EXPECTED_GENERATION", options.expectedGeneration());
        appendBool(cmd, "REPLACE", options.replace());
        FlowMaxActive.append(cmd, options.maxActiveMs());
        if (options.indexedAttributesPresent()) {
            append(cmd, "INDEXED_ATTRIBUTES", json(options.indexedAttributes()));
        }
        append(cmd, "INDEXED_STATE_META", options.indexedStateMeta());
        append(cmd, "MAX_RELEASES", options.maxReleases());
        append(cmd, "RETENTION_TTL_MS", options.retentionTtlMs());
        if (options.archivePresent()) {
            append(cmd, "ARCHIVE", options.archive() == null ? "NONE" : options.archive());
        }
        if (options.state() == null) {
            appendRetryPolicy(cmd, options.retry());
        } else {
            append(cmd, "STATE", options.state());
            append(cmd, "MODE", wireMode(options.mode()));
            appendRetryPolicy(cmd, options.retry());
        }
        for (Map.Entry<String, FlowStatePolicy> entry : options.states().entrySet()) {
            cmd.add("STATE");
            cmd.add(entry.getKey());
            FlowStatePolicy policy = entry.getValue();
            append(cmd, "MODE", wireMode(policy.mode()));
            appendRetryPolicy(cmd, policy.retry());
        }
        try {
            return FlowArchives.decodePolicyResponseArchive(command(cmd));
        } catch (FerricStoreException error) {
            if (options.archivePresent()) {
                throw FlowArchives.translatePolicyArchiveError(error);
            }
            throw error;
        }
    }

    private static void appendRetryPolicy(List<Object> cmd, RetryPolicy retry) {
        if (retry == null) {
            return;
        }
        append(cmd, "MAX_RETRIES", retry.maxRetries());
        append(cmd, "BACKOFF", retry.backoff());
        append(cmd, "BASE_MS", retry.baseMs());
        append(cmd, "MAX_MS", retry.maxMs());
        append(cmd, "JITTER_PCT", retry.jitterPct());
        append(cmd, "EXHAUSTED_TO", retry.exhaustedTo());
    }

    private static String wireMode(FlowStateMode mode) {
        return mode == null ? null : mode.name();
    }

    /**
     * Reads the rules for a kind of work.
     *
     * <pre>{@code
     * Map<?, ?> retry = (Map<?, ?>) client.policyGet("send-email", null).get("retry");
     * System.out.println("retries: " + retry.get("max_retries"));
     * }</pre>
     *
     * @param type the kind of work
     * @param state the rules that count in this state; {@code null} for the type itself
     * @return the rules; the server's defaults and a {@code generation} of 0 when none were set.
     *     The {@code archive} field, when present, is decoded to a {@link String} or {@code null};
     *     other text values remain undecoded {@code byte[]}.
     */
    public Map<String, Object> policyGet(String type, String state) {
        List<Object> cmd = args("FLOW.POLICY.GET", type);
        append(cmd, "STATE", state);
        return FlowArchives.decodePolicyArchiveField(Resp.parseKv(command(cmd)));
    }

    /**
     * Writes down that you are about to do something outside, such as charging a card, so a second
     * worker can see it if you crash. Then do it, giving the other system the same idempotency key,
     * and call {@link #effectConfirm(String, String, EffectStatusOptions)} or {@link
     * #effectFail(String, String, EffectStatusOptions)}.
     *
     * <p>Look at {@code decision} in the answer. {@code reserved}: you are the first, do it. {@code
     * already_reserved}: an earlier try got this far, so ask the other system whether it happened;
     * {@code status} is {@code confirmed} when it certainly did.
     *
     * <pre>{@code
     * for (FlowRecord order : client.claimDue(
     *         ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
     *     Map<String, Object> charge = client.effectReserve(order.id(), "charge", "payment",
     *             EffectReserveOptions.builder(order.leaseToken(), order.fencingToken())
     *                     .partitionKey(order.partitionKey())
     *                     .operationDigest("40.00 EUR")
     *                     .idempotencyKey(order.id() + "-charge")
     *                     .build());
     *     String decision = new String((byte[]) charge.get("decision"), StandardCharsets.UTF_8);
     *     System.out.println(decision.equals("reserved") ? "charge now" : "charged before?");
     * }
     * }</pre>
     *
     * @param id the Flow; you must hold it
     * @param effectKey the effect's name in this Flow, such as {@code charge}
     * @param effectType what kind it is, such as {@code payment}
     * @param options your tokens, what exactly will be done, and the idempotency key
     * @return the effect, with {@code decision} and {@code status}. Text in the answer is undecoded
     *     {@code byte[]}.
     * @throws NativeServerException if the effect was reserved before with another digest, or
     *     something required is missing
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     */
    public Map<String, Object> effectReserve(
            String id, String effectKey, String effectType, EffectReserveOptions options) {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireText(effectKey, "effect key");
        FlowValidation.requireText(effectType, "effect type");
        List<Object> cmd =
                args("FLOW.EFFECT.RESERVE", id, "EFFECT_KEY", effectKey, "EFFECT_TYPE", effectType);
        append(cmd, "PARTITION", options.partitionKey());
        append(cmd, "LEASE_TOKEN", options.leaseToken());
        append(cmd, "FENCING", options.fencingToken());
        append(cmd, "OPERATION_DIGEST", options.operationDigest());
        append(cmd, "IDEMPOTENCY_KEY", options.idempotencyKey());
        append(cmd, "GOVERNANCE_SCOPE", options.governanceScope());
        append(cmd, "NOW", options.nowMs());
        return Resp.parseKv(command(cmd));
    }

    /**
     * Says that a reserved effect was done. Saying it twice is fine.
     *
     * <pre>{@code
     * FlowRecord order = client.startAndClaim(
     *         StartAndClaimOptions.builder("order-1004", "ship-order", "paid", "w1").build());
     * client.effectReserve(order.id(), "charge", "payment",
     *         EffectReserveOptions.builder(order.leaseToken(), order.fencingToken())
     *                 .partitionKey(order.partitionKey())
     *                 .operationDigest("40.00 EUR")
     *                 .idempotencyKey(order.id() + "-charge")
     *                 .build());
     * client.effectConfirm(order.id(), "charge", EffectStatusOptions.builder()
     *         .partitionKey(order.partitionKey())
     *         .lease(order.leaseToken(), order.fencingToken())
     *         .externalId("ch_9")
     *         .build());
     * }</pre>
     *
     * @param id the Flow; you must hold it
     * @param effectKey the effect's name in this Flow
     * @param options your tokens, and what the other system calls it
     * @return the effect; {@code decision} is {@code confirmed}, or {@code already_applied} the
     *     second time. Text in the answer is undecoded {@code byte[]}.
     * @throws NativeServerException if the effect has another outcome already, or was never
     *     reserved
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     */
    public Map<String, Object> effectConfirm(
            String id, String effectKey, EffectStatusOptions options) {
        return effectStatus("FLOW.EFFECT.CONFIRM", id, effectKey, options);
    }

    /**
     * Says that a reserved effect was tried and did not happen. This is final: reserve one with
     * another key to try something else.
     *
     * <pre>{@code
     * FlowRecord order = client.startAndClaim(
     *         StartAndClaimOptions.builder("order-1005", "ship-order", "paid", "w1").build());
     * client.effectReserve(order.id(), "receipt-mail", "mail",
     *         EffectReserveOptions.builder(order.leaseToken(), order.fencingToken())
     *                 .partitionKey(order.partitionKey())
     *                 .operationDigest("receipt to ada@example.com")
     *                 .idempotencyKey(order.id() + "-receipt")
     *                 .build());
     * client.effectFail(order.id(), "receipt-mail", EffectStatusOptions.builder()
     *         .partitionKey(order.partitionKey())
     *         .lease(order.leaseToken(), order.fencingToken())
     *         .error("the address bounced")
     *         .build());
     * }</pre>
     *
     * @param id the Flow; you must hold it
     * @param effectKey the effect's name in this Flow
     * @param options your tokens, and what went wrong
     * @return the effect; {@code status} is {@code failed}. Text in the answer is undecoded {@code
     *     byte[]}.
     * @throws NativeServerException if the effect has another outcome already, or was never
     *     reserved
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     */
    public Map<String, Object> effectFail(
            String id, String effectKey, EffectStatusOptions options) {
        return effectStatus("FLOW.EFFECT.FAIL", id, effectKey, options);
    }

    /**
     * Says that a reserved effect was undone before it was confirmed, such as a room that was held
     * and let go. An effect that is confirmed is final: reserve a new one, such as {@code refund},
     * for undoing it.
     *
     * <pre>{@code
     * FlowRecord trip = client.startAndClaim(
     *         StartAndClaimOptions.builder("trip-4", "book-trip", "holding", "w1").build());
     * client.effectReserve(trip.id(), "hold-room", "booking",
     *         EffectReserveOptions.builder(trip.leaseToken(), trip.fencingToken())
     *                 .partitionKey(trip.partitionKey())
     *                 .operationDigest("room 12, 2 nights")
     *                 .idempotencyKey(trip.id() + "-room")
     *                 .build());
     * client.effectCompensate(trip.id(), "hold-room", EffectStatusOptions.builder()
     *         .partitionKey(trip.partitionKey())
     *         .lease(trip.leaseToken(), trip.fencingToken())
     *         .reason("the flight was full")
     *         .build());
     * }</pre>
     *
     * @param id the Flow; you must hold it
     * @param effectKey the effect's name in this Flow
     * @param options your tokens, and why
     * @return the effect; {@code status} is {@code compensated}. Text in the answer is undecoded
     *     {@code byte[]}.
     * @throws NativeServerException if the effect has an outcome already, or was never reserved
     * @throws StaleLeaseException if you do not hold the Flow any more, because your lease ended
     *     and another worker took it
     */
    public Map<String, Object> effectCompensate(
            String id, String effectKey, EffectStatusOptions options) {
        return effectStatus("FLOW.EFFECT.COMPENSATE", id, effectKey, options);
    }

    /**
     * Reads one effect of a Flow. You need not hold the Flow.
     *
     * <p>Was the card charged?
     *
     * <pre>{@code
     * Map<String, Object> charge = client.effectGet("order-1001", "charge", "customer-7");
     * boolean charged = charge != null
     *         && "confirmed".equals(new String((byte[]) charge.get("status"), StandardCharsets.UTF_8));
     * }</pre>
     *
     * @param id the Flow
     * @param effectKey the effect's name in this Flow
     * @param partitionKey the partition the Flow was created with; {@code null} for a Flow created
     *     without one
     * @return the effect, or {@code null} when it was never reserved. Text in the answer is
     *     undecoded {@code byte[]}.
     */
    public Map<String, Object> effectGet(String id, String effectKey, String partitionKey) {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireText(effectKey, "effect key");
        List<Object> cmd = args("FLOW.EFFECT.GET", id, "EFFECT_KEY", effectKey);
        append(cmd, "PARTITION", partitionKey);
        Object response = command(cmd);
        if (response == null
                || response instanceof List<?> list && list.isEmpty()
                || response instanceof Map<?, ?> map && map.isEmpty()) {
            return null;
        }
        return Resp.parseKv(response);
    }

    private Map<String, Object> effectStatus(
            String command, String id, String effectKey, EffectStatusOptions options) {
        FlowValidation.requireText(id, "flow id");
        FlowValidation.requireText(effectKey, "effect key");
        List<Object> cmd = args(command, id, "EFFECT_KEY", effectKey);
        append(cmd, "PARTITION", options.partitionKey());
        append(cmd, "LEASE_TOKEN", options.leaseToken());
        append(cmd, "FENCING", options.fencingToken());
        append(cmd, "EXTERNAL_ID", options.externalId());
        append(cmd, "ERROR", options.error());
        append(cmd, "REASON", options.reason());
        append(cmd, "LATENCY_MS", options.latencyMs());
        append(cmd, "NOW", options.nowMs());
        return Resp.parseKv(command(cmd));
    }

    /**
     * Removes ended Flows whose time is up, now. The server does this by itself, so you need it
     * only in tests or to free space at once.
     *
     * <pre>{@code
     * Map<String, Object> removed = client.retentionCleanup(1_000, null);
     * System.out.println(removed.get("flows") + " old Flows removed");
     * }</pre>
     *
     * @param limit how many Flows at most; {@code null} for the server's default
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return how much was removed: {@code flows}, {@code history}, {@code values} and more, each a
     *     {@link Long}
     */
    public Map<String, Object> retentionCleanup(Integer limit, Long nowMs) {
        List<Object> cmd = args("FLOW.RETENTION_CLEANUP");
        append(cmd, "LIMIT", limit);
        append(cmd, "NOW", nowMs);
        return Resp.parseKv(command(cmd));
    }

    /**
     * Changes a value only if it is still the one you read ("compare and swap"), so two programs
     * cannot overwrite each other's change. Needs the FerricStore (Elixir) server; ferricstore2 has
     * only Flows.
     *
     * <p>Only one of many callers may close the order:
     *
     * <pre>{@code
     * boolean mine = client.cas("order:1001:status", "open", "closing", null);
     * if (mine) {
     *     System.out.println("this program closes the order");
     * }
     * }</pre>
     *
     * @param key the key
     * @param expected the value you think is stored; compared after the codec has made it bytes, so
     *     an object must become the same bytes each time
     * @param value the new value
     * @param exSeconds remove the key after this many seconds; {@code null} keeps it
     * @return {@code true} if the value was changed; {@code false} if another value is stored or
     *     the key does not exist
     */
    public boolean cas(String key, Object expected, Object value, Long exSeconds) {
        List<Object> cmd = args("CAS", key, codec.encode(expected), codec.encode(value));
        append(cmd, "EX", exSeconds);
        Object response = command(cmd);
        return Boolean.TRUE.equals(response) || "1".equals(Resp.string(response));
    }

    /**
     * Takes a lock that all programs can see, so that only one does a piece of work at a time.
     * Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <p>The lock ends by itself after {@code ttlMs}, so a crashed program does not block the
     * others for ever. For the same reason, work that takes longer must {@link #extendLock(String,
     * String, long)}. For work that must be finished by someone after a crash, a Flow is the better
     * tool.
     *
     * <pre>{@code
     * String me = "importer-" + UUID.randomUUID();
     * try {
     *     client.lock("import:prices", me, 60_000);
     *     try {
     *         importPrices(List.of());
     *     } finally {
     *         client.unlock("import:prices", me);
     *     }
     * } catch (LockHeldException someoneElse) {
     *     System.out.println("the import runs already");
     * }
     * }</pre>
     *
     * @param key the name of the lock
     * @param owner who takes it; different for every program and run, because the same owner may
     *     take it again
     * @param ttlMs how long the lock holds, in milliseconds
     * @return {@code true} when you have it; also when this owner had it already, which starts the
     *     time anew
     * @throws LockHeldException if another owner has it
     */
    public boolean lock(String key, String owner, long ttlMs) {
        return CommandArgs.ok(command("LOCK", key, owner, ttlMs));
    }

    /**
     * Gives a lock back before its time is up. Needs the FerricStore (Elixir) server; ferricstore2
     * has only Flows.
     *
     * <pre>{@code
     * client.unlock("import:prices", "server-3");
     * }</pre>
     *
     * @param key the name of the lock
     * @param owner the same owner as in {@link #lock(String, String, long)}
     * @return 1; also when the lock was gone already
     * @throws LockNotOwnedException if another owner has it now
     */
    public long unlock(String key, String owner) {
        return Resp.number(command("UNLOCK", key, owner));
    }

    /**
     * Holds a lock for longer. Call it from time to time while long work runs. Needs the
     * FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <pre>{@code
     * client.extendLock("import:prices", "server-3", 60_000);
     * }</pre>
     *
     * @param key the name of the lock
     * @param owner the same owner as in {@link #lock(String, String, long)}
     * @param ttlMs how long to hold it from now, in milliseconds
     * @return 1
     * @throws LockNotOwnedException if you do not have the lock any more; stop the work it protects
     */
    public long extendLock(String key, String owner, long ttlMs) {
        return Resp.number(command("EXTEND", key, owner, ttlMs));
    }

    /**
     * Counts a request and says whether it is still within the limit, for example five sign-ups per
     * minute for one address. Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <p>A refused request is not counted. To let only so many Flows run at once, use {@link
     * #flowGovernance()} instead.
     *
     * <pre>{@code
     * if (!client.ratelimitAdd("signup:203.0.113.7", 60_000, 5, 1).allowed()) {
     *     System.out.println("too many tries, please wait");
     * }
     * }</pre>
     *
     * @param key what the limit is for, such as one customer or one address
     * @param windowMs the length of the window in milliseconds
     * @param max how much is allowed in one window
     * @param count how much this request uses; usually 1
     * @return whether the request may go on, and when to try again
     */
    public RateLimitResult ratelimitAdd(String key, long windowMs, long max, long count) {
        List<Object> response = Resp.list(command("RATELIMIT.ADD", key, windowMs, max, count));
        String status = response.isEmpty() ? "" : Resp.string(response.get(0));
        long used = response.size() > 1 ? Resp.number(response.get(1)) : 0;
        long remaining = response.size() > 2 ? Resp.number(response.get(2)) : 0;
        long resetMs = response.size() > 3 ? Resp.number(response.get(3)) : 0;
        return new RateLimitResult(
                status,
                used,
                remaining,
                resetMs,
                "allowed".equals(status),
                Map.of("response", response));
    }

    /**
     * Tells how the server keeps one key: its type, size, remaining time, and whether it is in
     * memory. Use it to find out why a key is slow or large. Needs the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * Object size = client.keyInfo("cart:42").get("value_size");
     * }</pre>
     *
     * @param key the key
     * @return {@code type}, {@code value_size}, {@code ttl_ms}, {@code hot_cache_status} and {@code
     *     last_write_shard}, each as {@code byte[]}; the type is {@code none} when there is no such
     *     key
     */
    public Map<String, Object> keyInfo(String key) {
        return Resp.parseKv(command("FERRICSTORE.KEY_INFO", key));
    }

    /**
     * Reads a cached value, or tells exactly one caller to compute it while the others wait for the
     * result.
     *
     * <p>It protects a slow source: when a popular entry expires, one program does the work and not
     * all of them at once. Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.
     *
     * <p>When {@link FetchOrComputeResult#shouldCompute()} is {@code true} it is your task: finish
     * with {@link #fetchOrComputeResult(String, Object, Object, long)}, or with {@link
     * #fetchOrComputeError(String, Object, String)} so that the others need not wait in vain. Not
     * possible over HTTP.
     *
     * <pre>{@code
     * FetchOrComputeResult report = client.fetchOrCompute("report:april", 30_000, null);
     * Object value = report.value();
     * if (report.shouldCompute()) {
     *     value = Map.of("orders", 42);
     *     client.fetchOrComputeResult("report:april", report.ownershipToken(), value, 3_600_000);
     * }
     * }</pre>
     *
     * @param key the key of the cached value
     * @param ttlMs how long the caller who computes may take, in milliseconds
     * @param hint a note for the one who computes, such as which query to run; {@code null} for
     *     none
     * @return the stored value, or the task to compute it. While another caller computes, this call
     *     waits for that result, at most until that caller's time is up
     * @throws IllegalArgumentException if the time is not positive
     * @throws FerricStoreException if the caller who computed the value reported an error
     */
    public FetchOrComputeResult fetchOrCompute(String key, long ttlMs, String hint) {
        if (ttlMs <= 0) {
            throw new IllegalArgumentException("FETCH_OR_COMPUTE ttlMs must be positive");
        }
        List<Object> response =
                Resp.list(
                        hint == null
                                ? command("FETCH_OR_COMPUTE", key, ttlMs)
                                : command("FETCH_OR_COMPUTE", key, ttlMs, hint));
        String status = response.isEmpty() ? "" : Resp.string(response.get(0));
        if ("hit".equals(status)) {
            if (response.size() != 2) {
                throw new FerricStoreException(
                        "FETCH_OR_COMPUTE hit response must contain exactly two values");
            }
            Object value =
                    response.get(1) instanceof byte[] bytes ? codec.decode(bytes) : response.get(1);
            return new FetchOrComputeResult(status, value, null, null, true, false);
        }
        if (!"compute".equals(status) || response.size() != 3) {
            throw new FerricStoreException(
                    "FETCH_OR_COMPUTE compute response must be [compute, hint, ownership_token]");
        }
        String computeHint = Resp.string(response.get(1));
        Object token = ownershipToken(response.get(2));
        return new FetchOrComputeResult(status, null, computeHint, token, false, true);
    }

    /**
     * Stores the value you computed after {@link #fetchOrCompute(String, long, String)} and hands
     * it to everyone who waits for it.
     *
     * <pre>{@code
     * FetchOrComputeResult report = client.fetchOrCompute("report:april", 30_000, null);
     * if (report.shouldCompute()) {
     *     client.fetchOrComputeResult(
     *             "report:april", report.ownershipToken(), Map.of("orders", 42), 3_600_000);
     * }
     * }</pre>
     *
     * @param key the same key
     * @param ownershipToken the token from {@link FetchOrComputeResult#ownershipToken()}
     * @param value the value; encoded by the client's codec
     * @param ttlMs how long the value stays in the cache, in milliseconds
     * @return {@code true} when it is stored
     * @throws IllegalArgumentException if the time is not positive
     * @throws LockNotOwnedException if you took too long and the task is no longer yours; the value
     *     is not stored
     */
    public boolean fetchOrComputeResult(
            String key, Object ownershipToken, Object value, long ttlMs) {
        if (ttlMs <= 0) {
            throw new IllegalArgumentException("FETCH_OR_COMPUTE_RESULT ttlMs must be positive");
        }
        return CommandArgs.ok(
                command(
                        "FETCH_OR_COMPUTE_RESULT",
                        key,
                        ownershipToken(ownershipToken),
                        codec.encode(value),
                        ttlMs));
    }

    /**
     * Says that computing the value failed, so those who wait get an error at once and the next
     * caller may try.
     *
     * <pre>{@code
     * FetchOrComputeResult report = client.fetchOrCompute("report:april", 30_000, null);
     * if (report.shouldCompute()) {
     *     client.fetchOrComputeError("report:april", report.ownershipToken(), "the database is down");
     * }
     * }</pre>
     *
     * @param key the same key
     * @param ownershipToken the token from {@link FetchOrComputeResult#ownershipToken()}
     * @param message why it failed; the waiting callers see it
     * @return {@code true} when the server took note
     */
    public boolean fetchOrComputeError(String key, Object ownershipToken, String message) {
        return CommandArgs.ok(
                command("FETCH_OR_COMPUTE_ERROR", key, ownershipToken(ownershipToken), message));
    }

    /**
     * Shows for every shard of the server whether it is healthy, its role, and its keys and memory.
     * For an operator to read. Needs the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * byte[] text = (byte[]) client.clusterHealth().get("value");
     * System.out.println(new String(text, StandardCharsets.UTF_8));
     * }</pre>
     *
     * @return a map with one entry, {@code value}: a text with one block per shard, as {@code
     *     byte[]}
     */
    public Map<String, Object> clusterHealth() {
        return Resp.parseKv(command("CLUSTER.HEALTH"));
    }

    /**
     * Shows keys and memory for every shard, and the totals. For an operator to read. Needs the
     * FerricStore (Elixir) server.
     *
     * <pre>{@code
     * byte[] text = (byte[]) client.clusterStats().get("value");
     * System.out.println(new String(text, StandardCharsets.UTF_8));
     * }</pre>
     *
     * @return a map with one entry, {@code value}: a text, as {@code byte[]}
     */
    public Map<String, Object> clusterStats() {
        return Resp.parseKv(command("CLUSTER.STATS"));
    }

    /**
     * Tells in which hash slot a key lives. Keys that you change in one transaction must share a
     * slot. Needs the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * boolean together = client.clusterKeyslot("{pen}:stock") == client.clusterKeyslot("{pen}:sold");
     * }</pre>
     *
     * @param key the key; when it has a part in braces, only that part counts
     * @return the slot, from 0
     */
    public long clusterKeyslot(String key) {
        return Resp.number(command("CLUSTER.KEYSLOT", key));
    }

    /**
     * Tells which shard has which hash slots. Needs the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * List<?> ranges = (List<?>) client.clusterSlots();
     * }</pre>
     *
     * @return a list of ranges, each with the first slot, the last slot and the shard
     */
    public Object clusterSlots() {
        return command("CLUSTER.SLOTS");
    }

    /**
     * Shows the members of the cluster, and which one leads each shard. For an operator to read.
     * Needs the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * byte[] text = (byte[]) client.clusterStatus().get("value");
     * System.out.println(new String(text, StandardCharsets.UTF_8));
     * }</pre>
     *
     * @return a map with one entry, {@code value}: a text, as {@code byte[]}
     */
    public Map<String, Object> clusterStatus() {
        return Resp.parseKv(command("CLUSTER.STATUS"));
    }

    /**
     * Tells what this server does in its cluster. Both servers know this command.
     *
     * <pre>{@code
     * String role = new String((byte[]) client.clusterRole(), StandardCharsets.UTF_8);
     * }</pre>
     *
     * @return as {@code byte[]}: {@code voter} for a member that takes part in decisions, also a
     *     server on its own; {@code replica} or another name for a member that only copies
     */
    public Object clusterRole() {
        return command("CLUSTER.ROLE");
    }

    /**
     * Adds a node to the cluster. A task for an operator. Needs the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * client.clusterJoin("ferricstore@node-3", false);
     * }</pre>
     *
     * @param node the name of the new node; the server must know it already
     * @param replace {@code true} to take the place of an older member with this name whose data is
     *     lost
     * @return {@code true} when it is a member
     * @throws FerricStoreException if the node is not known or cannot join
     */
    public boolean clusterJoin(String node, boolean replace) {
        return CommandArgs.ok(
                replace ? command("CLUSTER.JOIN", node, "REPLACE") : command("CLUSTER.JOIN", node));
    }

    /**
     * Takes the server you are connected to out of its cluster in an orderly way. A task for an
     * operator. Needs the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * client.clusterLeave();
     * }</pre>
     *
     * @return {@code true} when it has left
     * @throws FerricStoreException if it cannot leave
     */
    public boolean clusterLeave() {
        return CommandArgs.ok(command("CLUSTER.LEAVE"));
    }

    /**
     * Makes another node the leader of one shard, for example before you take a machine down. Needs
     * the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * client.clusterFailover(0, "ferricstore@node-2");
     * }</pre>
     *
     * @param shardIndex the shard, from 0
     * @param targetNode the node that shall lead it
     * @return {@code true} when the change is made
     * @throws FerricStoreException if the shard or the node does not exist
     */
    public boolean clusterFailover(long shardIndex, String targetNode) {
        return CommandArgs.ok(command("CLUSTER.FAILOVER", shardIndex, targetNode));
    }

    /**
     * Makes a member that only copies one that takes part in decisions. A task for an operator.
     * Both servers know this command.
     *
     * <pre>{@code
     * client.clusterPromote("ferricstore@node-3");
     * }</pre>
     *
     * @param node the name of the member
     * @return {@code true} when the cluster has accepted it
     * @throws FerricStoreException if the node is unknown, or if this server is on its own
     */
    public boolean clusterPromote(String node) {
        return CommandArgs.ok(command("CLUSTER.PROMOTE", node));
    }

    /**
     * Makes a member only copy, without a say in decisions. A task for an operator. Both servers
     * know this command.
     *
     * <pre>{@code
     * client.clusterDemote("ferricstore@node-3");
     * }</pre>
     *
     * @param node the name of the member
     * @return {@code true} when the cluster has accepted it
     * @throws FerricStoreException if the node is unknown, or if too few members would be left to
     *     decide
     */
    public boolean clusterDemote(String node) {
        return CommandArgs.ok(command("CLUSTER.DEMOTE", node));
    }

    /**
     * Reads or sets how writes with a certain key prefix are grouped. A longer window means more
     * writes per second and a longer wait for each. Needs the FerricStore (Elixir) server.
     *
     * <p>Sessions shall be stored quickly, statistics may wait a little:
     *
     * <pre>{@code
     * client.ferricstoreConfig("SET", "session", "window_ms", 1);
     * client.ferricstoreConfig("SET", "statistics", "window_ms", 5);
     * }</pre>
     *
     * @param args {@code GET} with an optional prefix, {@code SET} with prefix, {@code window_ms}
     *     and the milliseconds, or {@code RESET} with a prefix
     * @return the settings for {@code GET}, otherwise {@code OK}
     */
    public Object ferricstoreConfig(Object... args) {
        return command(prefix("FERRICSTORE.CONFIG", args));
    }

    /**
     * Reads the server's metrics in the text form of Prometheus. Needs the FerricStore (Elixir)
     * server.
     *
     * <pre>{@code
     * byte[] text = (byte[]) client.ferricstoreMetrics().get("value");
     * System.out.println(new String(text, StandardCharsets.UTF_8));
     * }</pre>
     *
     * @param args leave them out
     * @return a map with one entry, {@code value}: the metrics text, as {@code byte[]}
     */
    public Map<String, Object> ferricstoreMetrics(Object... args) {
        return Resp.parseKv(command(prefix("FERRICSTORE.METRICS", args)));
    }

    /**
     * Tells how many reads were answered from memory and how many had to go to disk, in total and
     * for each key prefix. Use it to see whether the server has enough memory. Needs the
     * FerricStore (Elixir) server.
     *
     * <pre>{@code
     * Object fromMemory = client.ferricstoreHotness("TOP", 5).get("hot_read_pct");
     * }</pre>
     *
     * @param args {@code TOP} and a number for how many prefixes to look at; 10 unless given
     * @return {@code hot_reads}, {@code cold_reads}, {@code hot_read_pct}, {@code
     *     cold_reads_per_second}, {@code top_n}, and {@code prefixes}: a list with one map for each
     *     prefix, which has {@code prefix}, {@code hot}, {@code cold} and {@code cold_pct}
     */
    public Map<String, Object> ferricstoreHotness(Object... args) {
        List<Object> answer = Resp.list(command(prefix("FERRICSTORE.HOTNESS", args)));
        int rows = 0;
        while (rows < answer.size() && !"prefix".equals(Resp.string(answer.get(rows)))) {
            rows += 2;
        }
        Map<String, Object> report = Resp.map(answer.subList(0, Math.min(rows, answer.size())));
        List<Map<String, Object>> prefixes = new ArrayList<>();
        for (int row = rows; row < answer.size(); row += HOTNESS_ROW) {
            prefixes.add(Resp.map(answer.subList(row, Math.min(row + HOTNESS_ROW, answer.size()))));
        }
        report.put("prefixes", List.copyOf(prefixes));
        return report;
    }

    /**
     * Removes the files of large values that no key uses any more. The server does this by itself;
     * call it to free disk space now. Needs the FerricStore (Elixir) server.
     *
     * <pre>{@code
     * List<?> freed = (List<?>) client.ferricstoreBlobgc();
     * }</pre>
     *
     * @param args leave them out
     * @return a flat list of names and numbers about what was removed
     */
    public Object ferricstoreBlobgc(Object... args) {
        return command(prefix("FERRICSTORE.BLOBGC", args));
    }

    /**
     * Checks the server's stored data for damage. Needs the FerricStore (Elixir) server. It reads a
     * lot, so run it when there is little to do.
     *
     * <pre>{@code
     * Map<?, ?> report = (Map<?, ?>) client.ferricstoreDoctor("CHECK");
     * }</pre>
     *
     * @param args {@code CHECK} to check now and wait for the answer, or {@code START}, {@code
     *     CHECK} to do it in the background
     * @return for {@code CHECK} a map with {@code status}, the single {@code checks}, and {@code
     *     duration_ms}
     */
    public Object ferricstoreDoctor(Object... args) {
        return command(prefix("FERRICSTORE.DOCTOR", args));
    }

    /**
     * Reads facts about the running server: version, uptime, memory, number of clients. Needs the
     * FerricStore (Elixir) server.
     *
     * <pre>{@code
     * System.out.println(client.serverInfo("server"));
     * }</pre>
     *
     * @param section one part, such as {@code server}, {@code clients}, {@code memory} or {@code
     *     stats}; {@code null} for all
     * @return lines of {@code name:value}
     */
    public String serverInfo(String section) {
        return Resp.string(section == null ? command("INFO") : command("INFO", section));
    }

    private SessionExecutorFactory sessionFactory() {
        if (executor instanceof SessionExecutorFactory factory) {
            return factory;
        }
        throw new IllegalStateException(
                "connection-affine sessions require the native TCP/TLS transport");
    }

    /**
     * Issues a short-lived, scoped ACL user ({@code ACL ISSUE}) for a worker or service. Requires
     * {@code ferricstore2} 0.2.17 or newer.
     *
     * <p>When {@link IssueTemporaryLoginOptions#maxSeconds()} is set, workers connecting with the
     * returned credentials automatically renew the login in the background and drain gracefully
     * when {@code maxExpiresAtMs} is reached. The returned {@link TemporaryLogin#toString()}
     * redacts the password as {@code [REDACTED]}.
     *
     * <pre>{@code
     * TemporaryLogin login = client.issueTemporaryLogin(
     *         IssueTemporaryLoginOptions.builder(300)
     *                 .maxSeconds(3_600)
     *                 .name("mailer")
     *                 .types("send-email", "send-sms")
     *                 .rules("~acme:*", "+@worker")
     *                 .build());
     * System.out.println("issued " + login.username() + ", canSelfRenew=" + login.canSelfRenew());
     * }</pre>
     *
     * @param options lifetime, optional maximum lifetime, prefix, Flow types, and ACL rules
     * @return the newly issued credentials and expiry timestamps
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws FerricStoreException if the server refuses the command, does not support temporary
     *     logins, or has not finalized cluster format upgrade
     */
    public TemporaryLogin issueTemporaryLogin(IssueTemporaryLoginOptions options) {
        List<Object> cmd = TemporaryLogins.issueCommand(options);
        try {
            return TemporaryLogins.parseIssued(command(cmd));
        } catch (FerricStoreException error) {
            throw TemporaryLogins.translateError("ISSUE", error);
        }
    }

    /**
     * Extends an existing temporary login's lifetime ({@code ACL RENEW <username> TTL <ttl_s>}).
     * Requires {@code ferricstore2} 0.2.17 or newer.
     *
     * <p>Issuers and admins may renew logins they own, and a temporary login issued with {@code
     * MAX} may renew itself up to its maximum lifetime (which {@link QueueWorker}, {@link
     * WorkflowWorker}, and {@link FlowPushSubscription} perform automatically).
     *
     * <pre>{@code
     * TemporaryLoginRenewal renewed = client.renewTemporaryLogin("mailer.abc", 600);
     * System.out.println(renewed.username() + " expires at " + renewed.expiresAtMs());
     * }</pre>
     *
     * @param username the temporary login username
     * @param ttlSeconds requested extension in seconds, from 1 to {@value
     *     IssueTemporaryLoginOptions#MAX_LIFETIME_SECONDS}
     * @return the updated expiry timestamps
     * @throws IllegalArgumentException if {@code username} is blank or {@code ttlSeconds} is out of
     *     range
     * @throws FerricStoreException if the login does not exist, permission is denied, or the server
     *     does not support temporary logins
     */
    public TemporaryLoginRenewal renewTemporaryLogin(String username, long ttlSeconds) {
        List<Object> cmd = TemporaryLogins.renewCommand(username, ttlSeconds);
        try {
            return TemporaryLogins.parseRenewReply(command(cmd)).renewal();
        } catch (FerricStoreException error) {
            throw TemporaryLogins.translateError("RENEW", error);
        }
    }

    /**
     * Revokes one or more temporary logins immediately ({@code ACL REVOKE}). Requires {@code
     * ferricstore2} 0.2.17 or newer.
     *
     * <pre>{@code
     * long revoked = client.revokeTemporaryLogins(
     *         RevokeTemporaryLoginsOptions.usernames("mailer.abc"));
     * long allMine = client.revokeTemporaryLogins(RevokeTemporaryLoginsOptions.all());
     * }</pre>
     *
     * @param options selects specific usernames, all caller-issued logins, or all logins by an
     *     issuer
     * @return the number of revoked temporary logins
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws FerricStoreException if permission is denied or the server does not support temporary
     *     logins
     */
    public long revokeTemporaryLogins(RevokeTemporaryLoginsOptions options) {
        List<Object> cmd = TemporaryLogins.revokeCommand(options);
        try {
            return Resp.number(command(cmd));
        } catch (FerricStoreException error) {
            throw TemporaryLogins.translateError("REVOKE", error);
        }
    }

    /**
     * Lists active temporary logins issued by the calling user ({@code ACL ISSUED}). Requires
     * {@code ferricstore2} 0.2.17 or newer.
     *
     * <pre>{@code
     * for (IssuedTemporaryLogin login : client.listTemporaryLogins()) {
     *     System.out.println(login.username() + " expires at " + login.expiresAtMs());
     * }
     * }</pre>
     *
     * @return active temporary logins owned by the calling user
     * @throws FerricStoreException if permission is denied or the server does not support temporary
     *     logins
     */
    public List<IssuedTemporaryLogin> listTemporaryLogins() {
        return listTemporaryLogins(ListTemporaryLoginsOptions.own());
    }

    /**
     * Lists active temporary logins matching the given filter ({@code ACL ISSUED}, {@code ACL
     * ISSUED ALL}, or {@code ACL ISSUED BY <issuer>}). Requires {@code ferricstore2} 0.2.17 or
     * newer.
     *
     * <pre>{@code
     * List<IssuedTemporaryLogin> byScaler =
     *         client.listTemporaryLogins(ListTemporaryLoginsOptions.byIssuer("scaler"));
     * }</pre>
     *
     * @param options selects caller-owned logins, all logins, or logins by one issuer
     * @return matching active temporary logins
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws FerricStoreException if permission is denied or the server does not support temporary
     *     logins
     */
    public List<IssuedTemporaryLogin> listTemporaryLogins(ListTemporaryLoginsOptions options) {
        List<Object> cmd = TemporaryLogins.listCommand(options);
        try {
            return TemporaryLogins.parseIssuedList(command(cmd));
        } catch (FerricStoreException error) {
            throw TemporaryLogins.translateError("ISSUED", error);
        }
    }

    /**
     * Reports that a worker is alive in a pool and returns the partitions assigned to it by
     * rendezvous hashing ({@code FLOW.WORKER_HEARTBEAT}, op {@code 0x0263}). Requires {@code
     * ferricstore2} 0.2.18 or newer and is handled by the cluster leader.
     *
     * <pre>{@code
     * WorkerHeartbeatResult beat = client.workerHeartbeat(
     *         WorkerHeartbeatOptions.builder("render", "gpu-1", List.of("anime", "photo", "comic"))
     *                 .ttlMs(30_000)
     *                 .build());
     * System.out.println("assigned=" + beat.assignedPartitions() + " epoch=" + beat.epoch());
     * }</pre>
     *
     * @param options pool name, worker name, candidate partitions, and optional TTL
     * @return assigned partitions, pool epoch, settling flag, and live worker count
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws WorkerHeartbeatUnsupportedException if the server does not support worker heartbeats
     */
    public WorkerHeartbeatResult workerHeartbeat(WorkerHeartbeatOptions options) {
        List<Object> cmd = WorkerHeartbeats.heartbeatCommand(options);
        requireWorkerHeartbeat();
        try {
            return WorkerHeartbeats.parseHeartbeat(command(cmd));
        } catch (FerricStoreException error) {
            throw WorkerHeartbeats.translateError("FLOW.WORKER_HEARTBEAT", error);
        }
    }

    /**
     * Removes a worker from a pool immediately on clean stop ({@code FLOW.WORKER_LEAVE}, op {@code
     * 0x0264}), so its partitions move to the remaining workers without waiting for TTL expiry.
     * Requires {@code ferricstore2} 0.2.18 or newer and is handled by the cluster leader.
     *
     * <pre>{@code
     * client.workerLeave("render", "gpu-1");
     * }</pre>
     *
     * @param pool worker pool name, 1 to 256 UTF-8 bytes
     * @param worker worker name, 1 to 256 UTF-8 bytes
     * @throws IllegalArgumentException if {@code pool} or {@code worker} is blank or exceeds 256
     *     bytes
     * @throws WorkerHeartbeatUnsupportedException if the server does not support worker heartbeats
     */
    public void workerLeave(String pool, String worker) {
        List<Object> cmd = WorkerHeartbeats.leaveCommand(pool, worker);
        requireWorkerHeartbeat();
        try {
            command(cmd);
        } catch (FerricStoreException error) {
            throw WorkerHeartbeats.translateError("FLOW.WORKER_LEAVE", error);
        }
    }

    void workerLeaveBestEffort(String pool, String worker, java.time.Duration timeout) {
        List<Object> cmd = WorkerHeartbeats.leaveCommand(pool, worker);
        try {
            requireWorkerHeartbeat();
            executeWithTimeout(cmd, timeout);
        } catch (FerricStoreException ignored) {
            // Best-effort cleanup on worker close/drain must never fail close.
        }
    }

    /**
     * Lists live workers in a pool using the server's default limit of 100 ({@code FLOW.WORKERS},
     * op {@code 0x0265}). Requires {@code ferricstore2} 0.2.18 or newer and is handled by the
     * cluster leader.
     *
     * <pre>{@code
     * WorkerPoolList pool = client.listWorkers("render");
     * System.out.println(pool.count() + " workers live");
     * }</pre>
     *
     * @param pool worker pool name, 1 to 256 UTF-8 bytes
     * @return live workers and pool metadata
     * @throws IllegalArgumentException if {@code pool} is blank or exceeds 256 bytes
     * @throws WorkerHeartbeatUnsupportedException if the server does not support worker heartbeats
     */
    public WorkerPoolList listWorkers(String pool) {
        return listWorkers(new ListWorkersOptions(pool));
    }

    /**
     * Lists live workers in a pool ({@code FLOW.WORKERS}, op {@code 0x0265}). Requires {@code
     * ferricstore2} 0.2.18 or newer and is handled by the cluster leader.
     *
     * <pre>{@code
     * WorkerPoolList pool = client.listWorkers(
     *         ListWorkersOptions.builder("render").limit(50).build());
     * for (PoolWorkerInfo worker : pool.workers()) {
     *     System.out.println(worker.worker() + " expires in " + worker.expiresInMs() + " ms");
     * }
     * }</pre>
     *
     * @param options pool name and optional limit (1..1,000)
     * @return live workers and pool metadata
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws WorkerHeartbeatUnsupportedException if the server does not support worker heartbeats
     */
    public WorkerPoolList listWorkers(ListWorkersOptions options) {
        List<Object> cmd = WorkerHeartbeats.listCommand(options);
        requireWorkerHeartbeat();
        try {
            return WorkerHeartbeats.parseList(command(cmd));
        } catch (FerricStoreException error) {
            throw WorkerHeartbeats.translateError("FLOW.WORKERS", error);
        }
    }

    /**
     * Reads S3 Flow archive status without pack object names ({@code FLOW.ARCHIVE.STATUS}, op
     * {@code 0x0266}). Requires {@code ferricstore2} 0.2.18 or newer and is handled by the cluster
     * leader.
     *
     * <pre>{@code
     * ArchiveStatus status = client.archiveStatus();
     * System.out.println("configured=" + status.configured() + " classes=" + status.classes());
     * }</pre>
     *
     * @return archive configuration, per-class statistics, and last error
     * @throws FlowArchiveUnsupportedException if the server does not support S3 Flow archive
     */
    public ArchiveStatus archiveStatus() {
        return archiveStatus(ArchiveStatusOptions.defaults());
    }

    /**
     * Reads S3 Flow archive status ({@code FLOW.ARCHIVE.STATUS}, op {@code 0x0266}). Requires
     * {@code ferricstore2} 0.2.18 or newer and is handled by the cluster leader.
     *
     * <pre>{@code
     * ArchiveStatus status = client.archiveStatus(ArchiveStatusOptions.withObjects());
     * System.out.println("objects=" + status.objects());
     * }</pre>
     *
     * @param options whether to include S3 object keys of stored packs
     * @return archive configuration, per-class statistics, last error, and optional object keys
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws FlowArchiveUnsupportedException if the server does not support S3 Flow archive
     */
    public ArchiveStatus archiveStatus(ArchiveStatusOptions options) {
        List<Object> cmd = FlowArchives.statusCommand(options);
        requireFlowArchive();
        try {
            return FlowArchives.parseStatus(command(cmd));
        } catch (FerricStoreException error) {
            throw FlowArchives.translateArchiveError("FLOW.ARCHIVE.STATUS", error, false);
        }
    }

    /**
     * Reads one archived Flow created without a named partition from S3 ({@code FLOW.ARCHIVE.GET},
     * op {@code 0x0267}). Requires {@code ferricstore2} 0.2.18 or newer; answered by any cluster
     * member with archive access.
     *
     * <p>Returns {@code null} only when no pack contains the Flow. Server or bucket errors are
     * always thrown as {@link FerricStoreException} and never converted into {@code null}. {@link
     * #get(String, String)} never falls back to the archive.
     *
     * <pre>{@code
     * ArchivedFlow archived = client.archiveGet("invoice-7");
     * if (archived != null) {
     *     System.out.println(archived.flow().state() + " in pack " + archived.archive().pack());
     * }
     * }</pre>
     *
     * @param id Flow identifier
     * @return the archived Flow decoded with the client's codec, or {@code null} if not found
     * @throws IllegalArgumentException if {@code id} is blank
     * @throws FlowArchiveUnsupportedException if the server does not support S3 Flow archive
     */
    public ArchivedFlow archiveGet(String id) {
        return archiveGet(new ArchiveGetOptions(id));
    }

    /**
     * Reads one archived Flow from S3 ({@code FLOW.ARCHIVE.GET}, op {@code 0x0267}). Requires
     * {@code ferricstore2} 0.2.18 or newer; answered by any cluster member with archive access.
     *
     * <p>Returns {@code null} only when no pack contains the Flow. Server or bucket errors (such as
     * frozen/damaged packs or unreachable object storage) are always thrown and never converted
     * into {@code null}. {@link #get(String, String)} never falls back to the archive.
     *
     * <pre>{@code
     * ArchivedFlow archived = client.archiveGet(ArchiveGetOptions.builder("invoice-7")
     *         .partitionKey("acme")
     *         .history(10)
     *         .build());
     * }</pre>
     *
     * @param options Flow id, optional partition, finish time range, history count, and max bytes
     * @return the archived Flow decoded with the client's codec, or {@code null} if not found
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws FlowArchiveUnsupportedException if the server does not support S3 Flow archive
     */
    public ArchivedFlow archiveGet(ArchiveGetOptions options) {
        List<Object> cmd = FlowArchives.getCommand(options);
        requireFlowArchive();
        try {
            return FlowArchives.parseOptionalArchivedFlow(command(cmd), codec);
        } catch (FerricStoreException error) {
            throw FlowArchives.translateArchiveError("FLOW.ARCHIVE.GET", error, false);
        }
    }

    /**
     * Lists one page of archived Flows from pack indexes ({@code FLOW.ARCHIVE.LIST}, op {@code
     * 0x0268}). Requires {@code ferricstore2} 0.2.18 or newer; answered by any cluster member with
     * archive access.
     *
     * <p>Continue paging while {@link ArchiveListPage#cursor()} is non-null, even if {@link
     * ArchiveListPage#flows()} is empty. Use {@link #iterateArchiveList(ArchiveListOptions)} for
     * automatic pagination and deduplication across overlapping packs.
     *
     * <pre>{@code
     * ArchiveListPage page = client.archiveList(ArchiveListOptions.builder("invoice")
     *         .partitionKey("acme")
     *         .limit(50)
     *         .build());
     * System.out.println("found " + page.flows().size() + ", cursor=" + page.cursor());
     * }</pre>
     *
     * @param options type and optional partition, state, finish time range, limit, and cursor
     * @return one page of summaries, next cursor, and any unreadable pack indexes
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws FlowArchiveUnsupportedException if the server does not support S3 Flow archive
     */
    public ArchiveListPage archiveList(ArchiveListOptions options) {
        List<Object> cmd = FlowArchives.listCommand(options);
        requireFlowArchive();
        try {
            return FlowArchives.parseListPage(command(cmd));
        } catch (FerricStoreException error) {
            throw FlowArchives.translateArchiveError("FLOW.ARCHIVE.LIST", error, false);
        }
    }

    /**
     * Iterates all archived Flows matching {@code options}, paging through {@link
     * #archiveList(ArchiveListOptions)} until {@code cursor == null} (including across empty pages
     * with a non-null cursor) and deduplicating {@code (partitionKey, id, version)} entries that
     * appear in multiple packs.
     *
     * <pre>{@code
     * for (ArchivedFlowSummary flow : client.iterateArchiveList(
     *         ArchiveListOptions.builder("invoice").partitionKey("acme").build())) {
     *     System.out.println(flow.id() + " v" + flow.version() + " (" + flow.state() + ")");
     * }
     * }</pre>
     *
     * @param options type and optional filters
     * @return deduplicating iterable over matching archived Flow summaries
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws FlowArchiveUnsupportedException if the server does not support S3 Flow archive
     */
    public Iterable<ArchivedFlowSummary> iterateArchiveList(ArchiveListOptions options) {
        Objects.requireNonNull(options, "options");
        requireFlowArchive();
        return FlowArchives.iterate(options, this::archiveList);
    }

    /**
     * Restores one archived Flow from S3 back to the node ({@code FLOW.ARCHIVE.RESTORE}, op {@code
     * 0x0269}) so it can be queried, read with {@link #get(String, String)}, or rewound. Requires
     * {@code ferricstore2} 0.2.18 or newer and is handled by the cluster leader.
     *
     * <pre>{@code
     * ArchivedFlow restored = client.archiveRestore(ArchiveRestoreOptions.builder("invoice-7")
     *         .partitionKey("acme")
     *         .retentionTtlMs(86_400_000L)
     *         .build());
     * System.out.println("restored " + restored.flow().id() + " from " + restored.archive().pack());
     * }</pre>
     *
     * @param options Flow id, optional partition, finish time range, and optional retention TTL
     * @return the restored Flow decoded with the client's codec and its archive location
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws FlowArchiveUnsupportedException if the server does not support S3 Flow archive
     * @throws FlowAlreadyExistsException if a Flow with this id already exists on the node
     * @throws FlowNotFoundException if no matching Flow exists in the archive
     * @throws ArchiveLaterRunUnavailableException if {@code toMs} was omitted and a newer pack is
     *     damaged/unreadable or a newer run's object was deleted
     * @throws OverloadedException if the server is busy or low on memory/disk
     */
    public ArchivedFlow archiveRestore(ArchiveRestoreOptions options) {
        List<Object> cmd = FlowArchives.restoreCommand(options);
        requireFlowArchive();
        try {
            return FlowArchives.parseArchivedFlow(command(cmd), codec);
        } catch (FerricStoreException error) {
            throw FlowArchives.translateArchiveError("FLOW.ARCHIVE.RESTORE", error, true);
        }
    }

    /**
     * Permanently erases a Flow from every archive pack containing it ({@code FLOW.ARCHIVE.ERASE},
     * op {@code 0x026A}). Requires {@code ferricstore2} 0.2.18 or newer, admin/dangerous
     * permissions, and is handled by the cluster leader.
     *
     * <p>Uses {@link ArchiveEraseOptions#timeout()} (60 seconds by default) on both native TCP/TLS
     * and HTTP transports. Errors and timeouts are always thrown and never treated as completed:
     * retry once the underlying reason is resolved.
     *
     * <pre>{@code
     * ArchiveEraseResult erased = client.archiveErase(ArchiveEraseOptions.builder("invoice-7")
     *         .partitionKey("acme")
     *         .build());
     * System.out.println("erased " + erased.flows() + " runs across " + erased.packs() + " packs");
     * }</pre>
     *
     * @param options Flow id, optional partition, finish time range, and timeout (default 60s)
     * @return counts of erased Flows and rewritten packs, plus any live copy still on the node
     * @throws NullPointerException if {@code options} is {@code null}
     * @throws FlowArchiveUnsupportedException if the server does not support S3 Flow archive
     * @throws OverloadedException if another erase is running or the archiver is busy
     */
    public ArchiveEraseResult archiveErase(ArchiveEraseOptions options) {
        List<Object> cmd = FlowArchives.eraseCommand(options);
        requireFlowArchive();
        try {
            return FlowArchives.parseEraseResult(executeWithTimeout(cmd, options.timeout()));
        } catch (FerricStoreException error) {
            throw FlowArchives.translateArchiveError("FLOW.ARCHIVE.ERASE", error, false);
        }
    }

    private Object executeWithTimeout(List<Object> cmd, java.time.Duration timeout) {
        List<Object> copied = copyArgs(cmd);
        if (executor instanceof NativeExecutor nativeExecutor) {
            return nativeExecutor.executeWithTimeout(copied, timeout);
        }
        if (executor instanceof HttpExecutor httpExecutor) {
            return httpExecutor.executeWithTimeout(copied, timeout);
        }
        return executor.execute(copied);
    }

    private void requireWorkerHeartbeat() {
        if (executor instanceof NativeExecutor nativeExecutor) {
            nativeExecutor.requireWorkerHeartbeat();
        }
    }

    private void requireFlowArchive() {
        if (executor instanceof NativeExecutor nativeExecutor) {
            nativeExecutor.requireFlowArchive();
        }
    }

    /**
     * Closes the connection. Commands that still wait for an answer fail. Closing twice does
     * nothing.
     *
     * <p>Stop your workers and push subscriptions first, so they can hand back what they hold. A
     * client made with {@code fromExecutor} leaves the executor open.
     */
    @Override
    public void close() {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            throw new FerricStoreException("failed to close FerricStore client", e);
        }
    }

    private List<Object> claimCommand(String command, ClaimDueOptions options) {
        rejectUnsupportedValueMaxBytes(options);
        rejectUnsupportedPreference(options);
        if (options.state() != null && !options.states().isEmpty()) {
            throw new IllegalArgumentException("state and states are mutually exclusive");
        }
        if (options.partitionKey() != null && !options.partitionKeys().isEmpty()) {
            throw new IllegalArgumentException(
                    "partitionKey and partitionKeys are mutually exclusive");
        }
        if (options.includeState() && !options.jobOnly()) {
            throw new IllegalArgumentException("includeState requires jobOnly=true");
        }
        if (options.includeAttributes() && !options.jobOnly()) {
            throw new IllegalArgumentException("includeAttributes requires jobOnly=true");
        }
        List<Object> cmd = args(command, options.type());
        if (options.states().isEmpty()) {
            append(cmd, "STATE", options.state());
        } else {
            options.states().forEach(state -> append(cmd, "STATE", state));
        }
        append(cmd, "WORKER", options.worker());
        append(cmd, "LEASE_MS", options.leaseMs() == 0 ? 30_000 : options.leaseMs());
        append(cmd, "LIMIT", options.limit() == 0 ? 1 : options.limit());
        append(cmd, "NOW", given(options.nowMs()));
        append(cmd, "PARTITION", options.partitionKey());
        if (!options.partitionKeys().isEmpty()) {
            cmd.add("PARTITIONS");
            cmd.add(options.partitionKeys().size());
            cmd.addAll(options.partitionKeys());
        }
        append(cmd, "PRIORITY", options.priority());
        append(cmd, "BLOCK", options.blockMs());
        appendPayloadRead(cmd, options.payload(), options.payloadMaxBytes());
        for (String value : options.values()) {
            append(cmd, "VALUE", value);
        }
        if (options.jobOnly()) {
            append(cmd, "RETURN", compactReturnMode(options, true));
        } else {
            append(cmd, "RETURN", "RECORDS");
        }
        appendBool(cmd, "RECLAIM_EXPIRED", options.reclaimExpired());
        append(cmd, "RECLAIM_RATIO", options.reclaimRatio());
        FlowForks.appendForkLane(cmd, options);
        ClaimPreference.append(cmd, options);
        return cmd;
    }

    private List<Object> reclaimCommand(ClaimDueOptions options) {
        rejectUnsupportedValueMaxBytes(options);
        if (!options.preferStates().isEmpty()) {
            throw new IllegalArgumentException("FLOW.RECLAIM does not support preferStates");
        }
        rejectUnsupportedPreference(options);
        if (!options.states().isEmpty()) {
            throw new IllegalArgumentException("FLOW.RECLAIM does not support states");
        }
        if (options.partitionKey() != null && !options.partitionKeys().isEmpty()) {
            throw new IllegalArgumentException(
                    "partitionKey and partitionKeys are mutually exclusive");
        }
        if (options.includeState() && !options.jobOnly()) {
            throw new IllegalArgumentException("includeState requires jobOnly=true");
        }
        if (options.includeAttributes() && !options.jobOnly()) {
            throw new IllegalArgumentException("includeAttributes requires jobOnly=true");
        }
        List<Object> cmd =
                args(
                        "FLOW.RECLAIM",
                        options.type(),
                        "WORKER",
                        options.worker(),
                        "LEASE_MS",
                        options.leaseMs() == 0 ? 30_000 : options.leaseMs(),
                        "LIMIT",
                        options.limit() == 0 ? 1 : options.limit());
        append(cmd, "NOW", given(options.nowMs()));
        append(cmd, "PARTITION", options.partitionKey());
        if (!options.partitionKeys().isEmpty()) {
            cmd.add("PARTITIONS");
            cmd.add(options.partitionKeys().size());
            cmd.addAll(options.partitionKeys());
        }
        append(cmd, "PRIORITY", options.priority());
        appendPayloadRead(cmd, options.payload(), options.payloadMaxBytes());
        for (String value : options.values()) {
            append(cmd, "VALUE", value);
        }
        if (options.jobOnly()) {
            append(cmd, "RETURN", compactReturnMode(options, false));
        } else {
            append(cmd, "RETURN", "RECORDS");
        }
        ClaimPreference.append(cmd, options);
        return cmd;
    }

    private void rejectUnsupportedPreference(ClaimDueOptions options) {
        if (executor instanceof NativeExecutor nativeExecutor) {
            nativeExecutor.requireClaimPreference(options);
        }
    }

    private static void rejectUnsupportedValueMaxBytes(ClaimDueOptions options) {
        if (options.valueMaxBytes() != null) {
            throw new IllegalArgumentException(
                    "Java FLOW.CLAIM_DUE/FLOW.RECLAIM helpers do not currently encode "
                            + "valueMaxBytes; use payloadMaxBytes for payloads or "
                            + "FLOW.VALUE.MGET maxBytes for named values");
        }
    }

    private void appendNamedCounts(
            List<Object> cmd, Map<String, ?> values, Map<String, String> valueRefs) {
        cmd.add(values.size());
        values.forEach(
                (name, value) -> {
                    cmd.add(name);
                    cmd.add(Encoded.of(codec, value));
                });
        cmd.add(valueRefs.size());
        valueRefs.forEach(
                (name, ref) -> {
                    cmd.add(name);
                    cmd.add(ref);
                });
    }

    private Map<String, Object> createItemMap(CreateItem item, CreateManyOptions shared) {
        Map<String, Object> mapped = new LinkedHashMap<>();
        mapped.put("id", item.id());
        mapped.put("payload", Encoded.of(codec, item.payload()));
        if (item.partitionKey() != null && !item.partitionKey().isEmpty()) {
            mapped.put("partition_key", item.partitionKey());
        }
        putEncodedValues(mapped, mergeValues(shared.values(), item.values()));
        Map<String, String> refs = mergeRefs(shared.valueRefs(), item.valueRefs());
        if (!refs.isEmpty()) {
            mapped.put("value_refs", refs);
        }
        FlowMaxActive.put(mapped, item.maxActiveMs());
        return mapped;
    }

    private Map<String, Object> childItemMap(ChildSpec child, SpawnChildrenOptions shared) {
        Map<String, Object> mapped = new LinkedHashMap<>();
        mapped.put("id", child.id());
        mapped.put("type", child.type());
        mapped.put("payload", Encoded.of(codec, child.payload()));
        String partition =
                child.partitionKey() == null || child.partitionKey().isEmpty()
                        ? shared.partitionKey()
                        : child.partitionKey();
        if (partition != null && !partition.isEmpty()) {
            mapped.put("partition_key", partition);
        }
        putEncodedValues(mapped, mergeValues(shared.values(), child.values()));
        Map<String, String> refs = mergeRefs(shared.valueRefs(), child.valueRefs());
        if (!refs.isEmpty()) {
            mapped.put("value_refs", refs);
        }
        FlowMaxActive.put(mapped, child.maxActiveMs());
        return mapped;
    }

    private void putEncodedValues(Map<String, Object> mapped, Map<String, ?> values) {
        if (values.isEmpty()) {
            return;
        }
        Map<String, Object> encoded = new LinkedHashMap<>();
        values.forEach((name, value) -> encoded.put(name, Encoded.of(codec, value)));
        mapped.put("values", encoded);
    }

    private static void requireRetryNamedValuesUnsupported(
            String command,
            Map<String, ?> values,
            Map<String, String> valueRefs,
            FlowMutationFields mutationFields) {
        FlowMutationFields fields =
                mutationFields == null ? FlowMutationFields.empty() : mutationFields;
        if (!values.isEmpty()
                || !valueRefs.isEmpty()
                || !fields.dropValues().isEmpty()
                || !fields.overrideValues().isEmpty()) {
            throw new UnsupportedOperationException(
                    command + " does not support named-value mutations in FerricStore OSS");
        }
    }

    private void appendClaimedItems(
            List<Object> cmd, String partitionKey, List<ClaimedItem> items) {
        cmd.add("ITEMS");
        for (ClaimedItem item : items) {
            cmd.add(item.id());
            if (partitionKey == null) {
                cmd.add(item.partitionKey());
            }
            cmd.add(item.leaseToken());
            cmd.add(item.fencingToken());
        }
    }

    private void appendFencedItems(
            List<Object> cmd, String partitionKey, List<FencedItem> items, boolean includeLease) {
        cmd.add("ITEMS");
        for (FencedItem item : items) {
            cmd.add(item.id());
            if (partitionKey == null) {
                cmd.add(item.partitionKey());
            }
            cmd.add(item.fencingToken());
            if (includeLease) {
                cmd.add(item.leaseToken() == null ? "-" : item.leaseToken());
            }
        }
    }

    @SuppressWarnings("PMD.AvoidCatchingNPE") // Preserve the established indexed validation error.
    private static List<Object> copyArgs(List<Object> args) {
        Objects.requireNonNull(args, "command args");
        try {
            return List.copyOf(args);
        } catch (NullPointerException error) {
            for (int index = 0; index < args.size(); index++) {
                if (args.get(index) == null) {
                    throw new IllegalArgumentException(
                            "Redis command argument cannot be null at index " + index, error);
                }
            }
            throw new IllegalArgumentException(
                    "Redis command arguments cannot contain null", error);
        }
    }

    private static String endpointScheme(String endpoint) {
        if (endpoint == null || endpoint.isBlank()) {
            return "";
        }
        int separator = endpoint.indexOf(':');
        return separator <= 0 ? "" : endpoint.substring(0, separator).toLowerCase(Locale.ROOT);
    }

    private static IllegalArgumentException unsupportedScheme() {
        return new IllegalArgumentException(
                "FerricStore SDK URLs must use ferric://, ferrics://, http://, or https://");
    }

    private static void validateFlowQuery(String query) {
        if (query == null || query.isBlank()) {
            throw new IllegalArgumentException("Flow query must not be blank");
        }
        if (query.getBytes(StandardCharsets.UTF_8).length > MAX_FLOW_QUERY_BYTES) {
            throw new IllegalArgumentException(
                    "Flow query must not exceed " + MAX_FLOW_QUERY_BYTES + " UTF-8 bytes");
        }
    }

    private static Map<String, Object> normalizeFlowQueryParams(Map<String, ?> params) {
        if (params == null || params.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> copy = new LinkedHashMap<>();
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
                    copy.put(name, value);
                });
        return Collections.unmodifiableMap(copy);
    }

    private List<FlowRecord> queryRecords(FlowQueries.Request request) {
        Map<String, Object> response = flowQuery(request.query(), request.params());
        if (!"ferric.flow.query.result/v1".equals(Resp.string(response.get("version")))) {
            throw new FerricStoreException("expected ferric.flow.query.result/v1 response");
        }
        if (!response.containsKey("records")) {
            throw new FerricStoreException("Flow query response is missing records");
        }
        return Resp.records(response.get("records"), codec);
    }

    private static Map<String, Object> mergeValues(Map<String, ?> base, Map<String, ?> item) {
        Map<String, Object> merged = new LinkedHashMap<>();
        if (base != null) {
            base.forEach(merged::put);
        }
        if (item != null) {
            item.forEach(merged::put);
        }
        return merged;
    }

    private static Map<String, String> mergeRefs(
            Map<String, String> base, Map<String, String> item) {
        Map<String, String> merged = new LinkedHashMap<>();
        if (base != null) {
            merged.putAll(base);
        }
        if (item != null) {
            merged.putAll(item);
        }
        return merged;
    }

    private FlowRecord recordOrGet(Object response, String id, String partitionKey) {
        if (response instanceof Map<?, ?> || response instanceof List<?>) {
            FlowRecord returned = Resp.optionalRecord(response, codec);
            if (returned != null) {
                return returned;
            }
        }
        FlowRecord stored = get(id, partitionKey);
        if (stored == null) {
            throw new FerricStoreException(
                    "FLOW command succeeded but record " + id + " was not found");
        }
        return stored;
    }

    private static List<Object> prefix(String command, Object[] rest) {
        List<Object> args = new ArrayList<>();
        args.add(command);
        for (Object value : rest) {
            args.add(value);
        }
        return args;
    }

    private static void validateClaimForFusedOrFallback(ClaimDueOptions options) {
        rejectUnsupportedValueMaxBytes(options);
        if (options.state() != null && !options.states().isEmpty()) {
            throw new IllegalArgumentException("state and states are mutually exclusive");
        }
        if (options.partitionKey() != null && !options.partitionKeys().isEmpty()) {
            throw new IllegalArgumentException(
                    "partitionKey and partitionKeys are mutually exclusive");
        }
    }

    private static void validateCompleteItemsPartitions(CompleteManyOptions complete) {
        if (complete.partitionKey() == null) {
            for (ClaimedItem item : complete.items()) {
                if (item.partitionKey() == null || item.partitionKey().isEmpty()) {
                    throw new IllegalArgumentException(
                            "mixed FLOW.COMPLETE_MANY items require partitionKey");
                }
            }
        }
    }

    private static boolean isCompleteManyCompactEligible(CompleteManyOptions complete) {
        return complete == null
                || (complete.result() == null
                        && complete.payload() == null
                        && complete.ttlMs() == null
                        && complete.values().isEmpty()
                        && complete.valueRefs().isEmpty()
                        && FlowMutationFields.empty().equals(complete.mutationFields()));
    }

    private static CompleteAndClaimResult toCompleteAndClaimResult(
            NativeCompactFlowCodec.DecodedCompleteAndClaim decoded,
            List<ClaimedItem> requestedItems) {
        RuntimeException completeError = null;
        if (decoded.completeError() != null) {
            completeError = toHalfException(decoded.completeError());
        } else if (!decoded.itemErrors().isEmpty()) {
            List<CompleteItemFailure> failures = new ArrayList<>(decoded.itemErrors().size());
            ClaimedItem fallback = new ClaimedItem("", "", 0L, null);
            for (NativeCompactFlowCodec.ItemError error : decoded.itemErrors()) {
                ClaimedItem item =
                        error.index() >= 0 && error.index() < requestedItems.size()
                                ? requestedItems.get(error.index())
                                : fallback;
                failures.add(toCompleteItemFailure(item, error.message()));
            }
            completeError = new CompleteItemsException(failures);
        }
        RuntimeException claimError =
                decoded.claimError() == null ? null : toHalfException(decoded.claimError());
        return new CompleteAndClaimResult(
                decoded.completedCount(), decoded.claimed(), completeError, claimError);
    }

    private static CompleteItemFailure toCompleteItemFailure(ClaimedItem item, String message) {
        return new CompleteItemFailure(item, message);
    }

    private static RuntimeException toHalfException(
            NativeCompactFlowCodec.ServerHalfError halfError) {
        Map<String, Object> errorMap = new LinkedHashMap<>();
        errorMap.put("code", "error");
        errorMap.put("message", halfError.message());
        return FerricStoreErrors.map(new NativeServerException(halfError.status(), errorMap));
    }

    private CompletableFuture<CompleteAndClaimResult> completeThenClaimAsync(
            CompleteManyOptions complete, ClaimDueOptions claim) {
        CompletableFuture<CompleteStepOutcome> completeStep;
        if (complete == null || complete.items().isEmpty()) {
            completeStep = CompletableFuture.completedFuture(new CompleteStepOutcome(0, null));
        } else {
            List<Object> completeCmd = completeManyCommand(complete);
            int expected = complete.items().size();
            completeStep =
                    commandAsync(completeCmd)
                            .handle(
                                    (response, failure) -> {
                                        if (failure != null) {
                                            Throwable unwrapped = AsyncFutures.unwrap(failure);
                                            RuntimeException runtime =
                                                    unwrapped instanceof RuntimeException ex
                                                            ? ex
                                                            : new FerricStoreException(
                                                                    "FLOW.COMPLETE_MANY failed",
                                                                    unwrapped);
                                            return new CompleteStepOutcome(0, runtime);
                                        }
                                        return parseFallbackCompleteMany(
                                                response, complete.items(), expected);
                                    });
        }
        return completeStep.thenCompose(
                done ->
                        claimJobsAsync(claim)
                                .handle(
                                        (claimed, claimFailure) -> {
                                            if (claimFailure != null) {
                                                Throwable unwrapped =
                                                        AsyncFutures.unwrap(claimFailure);
                                                RuntimeException runtime =
                                                        unwrapped instanceof RuntimeException ex
                                                                ? ex
                                                                : new FerricStoreException(
                                                                        "FLOW.CLAIM_DUE failed",
                                                                        unwrapped);
                                                return new CompleteAndClaimResult(
                                                        done.completed(),
                                                        List.of(),
                                                        done.error(),
                                                        runtime);
                                            }
                                            return new CompleteAndClaimResult(
                                                    done.completed(), claimed, done.error(), null);
                                        }));
    }

    private CompletableFuture<List<ClaimedItem>> claimJobsAsync(ClaimDueOptions options) {
        ClaimDueOptions jobOptions = jobOnly(options);
        try {
            rejectUnsupportedPreference(jobOptions);
        } catch (ClaimPreferenceUnsupportedException refusal) {
            return AsyncFutures.failed(refusal);
        }
        if (executor instanceof NativeExecutor nativeExecutor
                && NativeCompactFlowRequestCodec.isCompactClaimEligible(jobOptions)) {
            long leaseMs = jobOptions.leaseMs() == 0 ? 30_000L : jobOptions.leaseMs();
            int limit = jobOptions.limit() == 0 ? 1 : jobOptions.limit();
            return nativeExecutor.claimJobsCompactAsync(jobOptions, leaseMs, limit);
        }
        List<Object> cmd = claimCommand("FLOW.CLAIM_DUE", jobOptions);
        return commandAsync(cmd)
                .handle(
                        (response, failure) -> {
                            if (failure != null) {
                                Throwable unwrapped = AsyncFutures.unwrap(failure);
                                if (unwrapped instanceof FerricStoreException ferricError) {
                                    throw ClaimPreference.translateHttpRefusal(
                                            jobOptions, ferricError);
                                }
                                if (unwrapped instanceof Error error) {
                                    throw error;
                                }
                                throw new FerricStoreException("FLOW.CLAIM_DUE failed", unwrapped);
                            }
                            return Resp.claimedItems(response);
                        });
    }

    private List<Object> completeManyCommand(CompleteManyOptions options) {
        List<Object> cmd =
                args(
                        "FLOW.COMPLETE_MANY",
                        options.partitionKey() == null ? "MIXED" : options.partitionKey());
        appendEncoded(cmd, "RESULT", codec, options.result());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "TTL", options.ttlMs());
        append(cmd, "NOW", batchTime(options.nowMs()));
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        if (options.returnOkOnSuccess()) {
            append(cmd, "RETURN", "OK_ON_SUCCESS");
        }
        appendClaimedItems(cmd, options.partitionKey(), options.items());
        return cmd;
    }

    @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
    private static CompleteStepOutcome parseFallbackCompleteMany(
            Object response, List<ClaimedItem> items, int expected) {
        if (!(response instanceof List<?> outcomes)) {
            return new CompleteStepOutcome(expected, null);
        }
        int ok = 0;
        List<CompleteItemFailure> failures = new ArrayList<>();
        for (int index = 0; index < outcomes.size(); index++) {
            Object entry = outcomes.get(index);
            if (Resp.refusal(entry)) {
                ClaimedItem item =
                        index < items.size() ? items.get(index) : new ClaimedItem("", "", 0L, null);
                failures.add(new CompleteItemFailure(item, Resp.string(((List<?>) entry).get(1))));
            } else {
                ok++;
            }
        }
        return new CompleteStepOutcome(
                ok, failures.isEmpty() ? null : new CompleteItemsException(failures));
    }

    private record CompleteStepOutcome(int completed, RuntimeException error) {}

    private static ClaimDueOptions jobOnly(ClaimDueOptions options) {
        if (options.jobOnly()) {
            return options;
        }
        return new ClaimDueOptions(
                options.type(),
                options.state(),
                options.states(),
                options.worker(),
                options.partitionKey(),
                options.partitionKeys(),
                options.leaseMs(),
                options.limit(),
                options.nowMs(),
                options.blockMs(),
                options.priority(),
                options.reclaimExpired(),
                options.reclaimRatio(),
                options.payload(),
                options.payloadMaxBytes(),
                options.values(),
                options.valueMaxBytes(),
                true,
                options.includeState(),
                options.includeAttributes(),
                options.forkGroup(),
                options.forkArm(),
                options.preferPartitions(),
                options.preferWindowMs(),
                options.preferStates());
    }

    private static String compactReturnMode(ClaimDueOptions options, boolean includeStateAllowed) {
        if (includeStateAllowed && options.includeState() && options.includeAttributes()) {
            return "JOBS_COMPACT_STATE_ATTRS";
        }
        if (includeStateAllowed && options.includeState()) {
            return "JOBS_COMPACT_STATE";
        }
        return options.includeAttributes() ? "JOBS_COMPACT_ATTRS" : "JOBS_COMPACT";
    }

    private static String json(Object value) {
        try {
            return JSON.writeValueAsString(value);
        } catch (JsonProcessingException error) {
            throw new IllegalArgumentException("Flow policy value is not JSON-compatible", error);
        }
    }

    private static String requiredPartition(CreateItem item) {
        if (item.partitionKey() == null || item.partitionKey().isEmpty()) {
            throw new IllegalArgumentException("mixed createMany items require partition key");
        }
        return item.partitionKey();
    }

    private static Object ownershipToken(Object value) {
        if (value instanceof String token && !token.isEmpty()) {
            return token;
        }
        if (value instanceof byte[] token && token.length > 0) {
            return token;
        }
        throw new IllegalArgumentException(
                "fetch_or_compute ownership token must be a non-empty string or byte array");
    }

    /** The value of an option that the caller set, or null for the clock of the server. */
    private static Long given(long timeMs) {
        return timeMs == 0 ? null : timeMs;
    }

    /** The compact form of a batch always carries a time. */
    private static long batchTime(long timeMs) {
        return timeMs == 0 ? nowMs() : timeMs;
    }

    private static long nowMs() {
        return System.currentTimeMillis();
    }

    private static String defaultState(String state) {
        return state == null || state.isEmpty() ? "queued" : state;
    }
}
