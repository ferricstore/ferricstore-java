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
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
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
    private final CommandExecutor executor;
    private final AutoCloseable closeable;
    private final Codec codec;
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

    private FerricStoreClient(CommandExecutor executor, AutoCloseable closeable, Codec codec) {
        this.executor = executor;
        this.closeable = closeable;
        this.codec = codec == null ? new RawCodec() : codec;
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
        this.flowSchedules = new FlowSchedules(executor);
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
     * <strong>A native client whose connection was lost, for example because the server restarted,
     * does not connect again.</strong> Its commands then fail with a {@link
     * NativeProtocolException}: close it and connect a new one. An HTTP client has no such
     * connection and goes on.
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
     * Executes an FQL1 query via {@code FLOW.QUERY} and returns its versioned result envelope.
     *
     * <p>Collection queries ({@code RETURN RECORDS}) and counts ({@code RETURN COUNT}) on {@code
     * FROM runs} require exactly one {@code partition_key = @param} equality predicate. Point reads
     * ({@code RETURN RECORD}) and {@code FROM events} queries require {@code run_id = @id}. Queries
     * may also be prefixed with {@code EXPLAIN} or {@code EXPLAIN ANALYZE} (without {@code
     * CURSOR}).
     *
     * @param query non-blank FQL1 query string (at most 16,384 UTF-8 bytes)
     * @param params bind parameter map without {@code @} prefixes; {@code null} is treated as an
     *     empty map
     * @return versioned result envelope (typically {@code ferric.flow.query.result/v1})
     * @throws IllegalArgumentException if {@code query} is blank or exceeds 16 KiB, or if {@code
     *     params} contains a blank key or {@code null} value
     * @throws FlowQueryException if the server rejects the query with a structured FQL1 or query
     *     engine diagnostic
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
     * Executes an FQL1 query via {@code FLOW.QUERY} without blocking for its response.
     *
     * <p>Validation errors are thrown synchronously; server-side query diagnostics complete the
     * returned future exceptionally with {@link FlowQueryException}.
     *
     * @param query non-blank FQL1 query string (at most 16,384 UTF-8 bytes)
     * @param params bind parameter map without {@code @} prefixes; {@code null} is treated as an
     *     empty map
     * @return future resolving to the versioned query result envelope
     * @throws IllegalArgumentException if {@code query} is blank or exceeds 16 KiB, or if {@code
     *     params} contains a blank key or {@code null} value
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

    public FlowSteps flowSteps() {
        return flowSteps;
    }

    /** Atomically advances a claimed workflow and returns its refreshed lease and fence. */
    public ClaimedItem advance(ClaimedFlow job, String toState) {
        return durableSteps.advance(DurableSteps.compact(job), toState);
    }

    /** Atomically advances a claimed workflow using explicit lease timing controls. */
    public ClaimedItem advance(ClaimedFlow job, String toState, DurableStepOptions options) {
        return durableSteps.advance(DurableSteps.compact(job), toState, options);
    }

    /** Atomically advances a claimed workflow without blocking for its response. */
    public CompletableFuture<ClaimedItem> advanceAsync(ClaimedFlow job, String toState) {
        return durableSteps.advanceAsync(DurableSteps.compact(job), toState);
    }

    /** Asynchronously advances a claim using explicit lease timing controls. */
    public CompletableFuture<ClaimedItem> advanceAsync(
            ClaimedFlow job, String toState, DurableStepOptions options) {
        return durableSteps.advanceAsync(DurableSteps.compact(job), toState, options);
    }

    /**
     * Executes and journals a named closure, advances the workflow, and returns its stored result.
     *
     * <p>The name must remain stable across retries. External operations must also use a stable
     * provider idempotency key because a worker can stop after the external call succeeds but
     * before FerricStore commits the journal entry.
     */
    public DurableStepResult<Object> step(
            ClaimedFlow job, String name, Callable<?> run, String toState) {
        return durableSteps.step(DurableSteps.compact(job), name, run, toState);
    }

    /** Executes a durable step using explicit lease timing controls. */
    public DurableStepResult<Object> step(
            ClaimedFlow job,
            String name,
            Callable<?> run,
            String toState,
            DurableStepOptions options) {
        return durableSteps.step(DurableSteps.compact(job), name, run, toState, options);
    }

    /** Executes a durable step and decodes both first-run and replay results as {@code type}. */
    public <T> DurableStepResult<T> step(
            ClaimedFlow job,
            String name,
            Callable<? extends T> run,
            String toState,
            Class<T> type) {
        return step(job, name, run, toState, type, DurableStepOptions.defaults());
    }

    /** Executes a typed durable step using explicit lease timing controls. */
    public <T> DurableStepResult<T> step(
            ClaimedFlow job,
            String name,
            Callable<? extends T> run,
            String toState,
            Class<T> type,
            DurableStepOptions options) {
        return durableSteps.step(DurableSteps.compact(job), name, run, toState, options, type);
    }

    /** Executes a durable step with a caller-supplied replay decoder. */
    public <T> DurableStepResult<T> step(
            ClaimedFlow job,
            String name,
            Callable<? extends T> run,
            String toState,
            DurableResultDecoder<T> resultDecoder) {
        return step(job, name, run, toState, resultDecoder, DurableStepOptions.defaults());
    }

    /** Executes a custom-decoded durable step using explicit lease timing controls. */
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
     * Asynchronous durable-step API with the same replay and fencing semantics as {@link #step}.
     */
    public CompletableFuture<DurableStepResult<Object>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<?>> run,
            String toState) {
        return durableSteps.stepAsync(DurableSteps.compact(job), name, run, toState);
    }

    /** Asynchronously executes a durable step using explicit lease timing controls. */
    public CompletableFuture<DurableStepResult<Object>> stepAsync(
            ClaimedFlow job,
            String name,
            Supplier<? extends CompletionStage<?>> run,
            String toState,
            DurableStepOptions options) {
        return durableSteps.stepAsync(DurableSteps.compact(job), name, run, toState, options);
    }

    /**
     * Asynchronously executes a durable step and invokes the user closure on a caller-owned
     * executor. The executor must dispatch instead of running the closure inline; the SDK rejects
     * inline execution before application code runs and does not close the executor.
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

    /** Asynchronously executes a durable step with a type-safe replay result. */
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

    /** Asynchronously executes a typed durable step with explicit timing controls. */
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

    /** Asynchronously executes a typed durable closure on a caller-owned, dispatching executor. */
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

    /** Asynchronously executes a durable step with a caller-supplied replay decoder. */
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

    /** Asynchronously executes a custom-decoded durable step with explicit timing controls. */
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
     * Asynchronously executes a custom-decoded durable closure on a caller-owned, dispatching
     * executor.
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

    public FlowInsights flowInsights() {
        return flowInsights;
    }

    public FlowSchedules flowSchedules() {
        return flowSchedules;
    }

    public FlowGovernance flowGovernance() {
        return flowGovernance;
    }

    /** Flow forks: FLOW.FORK, FLOW.FORK.GET and FLOW.FORK.CANCEL (FerricStore 0.12.25+). */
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

    public Object create(CreateOptions options) {
        long now = options.nowMs() == 0 ? nowMs() : options.nowMs();
        long runAt = options.runAtMs() == 0 ? now : options.runAtMs();
        List<Object> cmd =
                args(
                        "FLOW.CREATE",
                        options.id(),
                        "TYPE",
                        options.type(),
                        "STATE",
                        defaultState(options.state()),
                        "NOW",
                        now);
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

    public Object createMany(CreateManyOptions options) {
        if (options.items().isEmpty()) {
            return List.of();
        }
        long now = options.nowMs() == 0 ? nowMs() : options.nowMs();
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
                cmd.add(codec.encode(item.payload()));
                appendNamedCounts(cmd, item.values(), item.valueRefs());
            }
        } else {
            appendNamedValues(cmd, codec, options.values(), options.valueRefs());
            cmd.add("ITEMS");
            for (CreateItem item : options.items()) {
                cmd.add(item.id());
                if ("MIXED".equals(wirePartition)) {
                    cmd.add(requiredPartition(item));
                }
                cmd.add(codec.encode(item.payload()));
            }
        }
        return command(cmd);
    }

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
                        options.leaseMs(),
                        "NOW",
                        options.nowMs() == 0 ? nowMs() : options.nowMs());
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

    public Map<String, Object> valuePut(
            Object value, String name, String ownerFlowId, String partitionKey, Long ttlMs) {
        return valuePut(value, name, ownerFlowId, partitionKey, ttlMs, null);
    }

    public Map<String, Object> valuePut(
            Object value,
            String name,
            String ownerFlowId,
            String partitionKey,
            Long ttlMs,
            Boolean override) {
        List<Object> cmd = args("FLOW.VALUE.PUT", codec.encode(value), "NOW", nowMs());
        append(cmd, "PARTITION", partitionKey);
        append(cmd, "OWNER_FLOW_ID", ownerFlowId);
        append(cmd, "NAME", name);
        appendBool(cmd, "OVERRIDE", override);
        append(cmd, "TTL", ttlMs);
        return Resp.parseKv(command(cmd));
    }

    public List<Object> valueMGet(List<String> refs) {
        return valueMGet(refs, null);
    }

    public List<Object> valueMGet(List<String> refs, Long maxBytes) {
        if (refs.isEmpty()) {
            return List.of();
        }
        List<Object> cmd = args("FLOW.VALUE.MGET");
        cmd.addAll(refs);
        append(cmd, "MAX_BYTES", maxBytes);
        return Resp.list(command(cmd)).stream()
                .map(item -> item instanceof byte[] bytes ? codec.decode(bytes) : item)
                .toList();
    }

    public Object signal(
            String id,
            String signal,
            String transitionTo,
            String partitionKey,
            Map<String, ?> values) {
        return signal(id, signal, transitionTo, partitionKey, values, List.of());
    }

    public Object signal(
            String id,
            String signal,
            String transitionTo,
            String partitionKey,
            Map<String, ?> values,
            List<String> ifStates) {
        SignalOptions.Builder options = SignalOptions.builder(signal).partitionKey(partitionKey);
        ifStates.forEach(options::ifState);
        if (transitionTo != null) {
            options.transitionTo(transitionTo);
        }
        values.forEach(options::value);
        return signal(id, options.build());
    }

    public Object signal(String id, SignalOptions options) {
        List<Object> cmd = args("FLOW.SIGNAL", id, "SIGNAL", options.signal());
        append(cmd, "PARTITION", options.partitionKey());
        append(cmd, "IDEMPOTENCY", options.idempotencyKey());
        options.ifStates().forEach(ifState -> append(cmd, "IF_STATE", ifState));
        append(cmd, "TRANSITION_TO", options.transitionTo());
        append(cmd, "RUN_AT", options.runAtMs());
        Object effectiveNow = options.nowMs();
        if (effectiveNow == null) {
            effectiveNow = nowMs();
        }
        append(cmd, "NOW", effectiveNow);
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        appendNames(cmd, "DROP_VALUE", options.dropValues());
        appendNames(cmd, "OVERRIDE_VALUE", options.overrideValues());
        return command(cmd);
    }

    public List<FlowRecord> claimDue(ClaimDueOptions options) {
        List<Object> cmd = claimCommand("FLOW.CLAIM_DUE", options);
        return OmittedPayloads.hydrate(
                Resp.records(command(cmd), codec), options, codec, this::command);
    }

    CompletableFuture<List<FlowRecord>> claimDueAsyncForWorker(ClaimDueOptions options) {
        List<Object> cmd = claimCommand("FLOW.CLAIM_DUE", options);
        return AsyncFutures.map(commandAsync(cmd), response -> Resp.records(response, codec))
                .thenCompose(
                        records ->
                                OmittedPayloads.hydrateAsync(
                                        records, options, codec, this::commandAsync));
    }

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
        return Resp.claimedItems(command(cmd));
    }

    /**
     * Completes a batch of claimed jobs and claims the next batch in one native round trip when the
     * server advertises {@code flow_complete_and_claim_v1} and both sides fit the compact wire
     * format; otherwise runs {@link #completeMany(CompleteManyOptions)} then {@link
     * #claimJobs(ClaimDueOptions)} (unless {@link CompleteAndClaimOptions#noFallback()} is set).
     *
     * <p>The choice between fused and two-call execution is made locally before sending anything so
     * a request the server may already have executed is never sent twice.
     */
    public CompleteAndClaimResult completeAndClaim(CompleteAndClaimOptions options) {
        return AsyncFutures.await(
                completeAndClaimAsync(options),
                error ->
                        new FerricStoreException(
                                "FLOW.COMPLETE_AND_CLAIM was interrupted while waiting", error));
    }

    /** Asynchronous variant of {@link #completeAndClaim(CompleteAndClaimOptions)}. */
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
     * Opens a credit-based push subscription (ADR-037) on a native connection whose server
     * advertises {@code flow_push_batch_v1}.
     */
    public FlowPushSubscription openPushSubscription(PushSubscriptionOptions options) {
        Objects.requireNonNull(options, "options");
        if (!(executor instanceof NativeExecutor nativeExecutor)) {
            throw new FlowPushUnsupportedException(
                    "FLOW.PUSH.SUBSCRIBE requires a native TCP/TLS connection");
        }
        return nativeExecutor.openPushSubscription(options);
    }

    public List<FlowRecord> reclaim(ClaimDueOptions options) {
        List<Object> cmd = reclaimCommand(options);
        return OmittedPayloads.hydrate(
                Resp.records(command(cmd), codec), options, codec, this::command);
    }

    public List<ClaimedItem> reclaimJobs(ClaimDueOptions options) {
        List<Object> cmd = reclaimCommand(jobOnly(options));
        return Resp.claimedItems(command(cmd));
    }

    public Object extendLease(
            String id, String leaseToken, long fencingToken, long leaseMs, String partitionKey) {
        List<Object> cmd =
                args(
                        "FLOW.EXTEND_LEASE",
                        id,
                        leaseToken,
                        "FENCING",
                        fencingToken,
                        "LEASE_MS",
                        leaseMs,
                        "NOW",
                        nowMs());
        append(cmd, "PARTITION", partitionKey);
        return command(cmd);
    }

    public Object transition(TransitionOptions options) {
        Object response = command(transitionCommand(options));
        return options.returnRecord()
                ? recordOrGet(response, options.id(), options.partitionKey())
                : response;
    }

    public Object complete(CompleteOptions options) {
        Object response = command(completeCommand(options));
        return options.returnRecord()
                ? recordOrGet(response, options.id(), options.partitionKey())
                : response;
    }

    public Object retry(RetryOptions options) {
        Object response = command(retryCommand(options));
        return options.returnRecord()
                ? recordOrGet(response, options.id(), options.partitionKey())
                : response;
    }

    /**
     * Hands a claimed Flow back with no attempt spent. Needs {@code ferricstore2} 0.2.11 or newer.
     * Repeating the same release is safe.
     */
    public void release(ReleaseOptions options) {
        command(releaseCommand(options));
    }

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
        long now = options.nowMs() == 0 ? nowMs() : options.nowMs();
        long runAt = options.runAtMs() == 0 ? now : options.runAtMs();
        List<Object> cmd =
                args(
                        "FLOW.TRANSITION",
                        options.id(),
                        options.fromState(),
                        options.toState(),
                        "LEASE_TOKEN",
                        options.leaseToken(),
                        "FENCING",
                        options.fencingToken(),
                        "NOW",
                        now);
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
                        options.fencingToken(),
                        "NOW",
                        options.nowMs() == 0 ? nowMs() : options.nowMs());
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
                        options.fencingToken(),
                        "NOW",
                        options.nowMs() == 0 ? nowMs() : options.nowMs());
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
                        options.fencingToken(),
                        "NOW",
                        options.nowMs() == 0 ? nowMs() : options.nowMs());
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
                        options.fencingToken(),
                        "NOW",
                        options.nowMs() == 0 ? nowMs() : options.nowMs());
        append(cmd, "PARTITION", options.partitionKey());
        appendEncoded(cmd, "ERROR", codec, options.error());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "TTL", options.ttlMs());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        return cmd;
    }

    public Object cancel(CancelOptions options) {
        List<Object> cmd =
                args(
                        "FLOW.CANCEL",
                        options.id(),
                        "FENCING",
                        options.fencingToken(),
                        "NOW",
                        options.nowMs() == 0 ? nowMs() : options.nowMs());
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

    public Object completeMany(CompleteManyOptions options) {
        if (options.items().isEmpty()) {
            return List.of();
        }
        return recordsOrResponse(command(completeManyCommand(options)));
    }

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
        append(cmd, "NOW", options.nowMs() == 0 ? nowMs() : options.nowMs());
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        if (options.returnOkOnSuccess()) {
            append(cmd, "RETURN", "OK_ON_SUCCESS");
        }
        appendFencedItems(cmd, options.partitionKey(), options.items(), true);
        return recordsOrResponse(command(cmd));
    }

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
        append(cmd, "NOW", options.nowMs() == 0 ? nowMs() : options.nowMs());
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        appendClaimedItems(cmd, options.partitionKey(), options.items());
        return recordsOrResponse(command(cmd));
    }

    /**
     * Hands claimed Flows back with no attempt spent. Needs {@code ferricstore2} 0.2.11 or newer.
     * Unless the options are independent, the server takes all of them or none.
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
        append(cmd, "NOW", options.nowMs() == 0 ? nowMs() : options.nowMs());
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendClaimedItems(cmd, options.partitionKey(), options.items());
        return FlowReleases.parse(command(cmd), options.items());
    }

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
        append(cmd, "NOW", options.nowMs() == 0 ? nowMs() : options.nowMs());
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        appendClaimedItems(cmd, options.partitionKey(), options.items());
        return recordsOrResponse(command(cmd));
    }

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
        append(cmd, "NOW", options.nowMs() == 0 ? nowMs() : options.nowMs());
        appendBool(cmd, "INDEPENDENT", options.independent());
        appendMutationFields(cmd, options.mutationFields());
        appendNamedValues(cmd, codec, options.values(), options.valueRefs());
        appendFencedItems(cmd, options.partitionKey(), options.items(), false);
        return recordsOrResponse(command(cmd));
    }

    public FlowRecord get(String id, String partitionKey) {
        List<Object> cmd = args("FLOW.GET", id);
        append(cmd, "PARTITION", partitionKey);
        return Resp.optionalRecord(command(cmd), codec);
    }

    /**
     * Lists durable runs of {@code type} in {@code partitionKey} and {@code state} (defaults to
     * {@code "queued"} when {@code state} is {@code null}), ordered by {@code updated_at_ms ASC}.
     *
     * @param type non-blank Flow type name
     * @param state optional state name; defaults to {@code "queued"} when {@code null}
     * @param partitionKey required non-blank partition key
     * @param count maximum records to return ({@code 1..=100}, or {@code 0} for the default 100)
     * @return matching Flow records decoded with the client codec
     * @throws FlowQueryException if the server rejects the underlying {@code FLOW.QUERY}
     */
    public List<FlowRecord> list(String type, String state, String partitionKey, int count) {
        return queryRecords(FlowQueries.list(type, state, partitionKey, count));
    }

    public Object rewind(
            String id,
            String toEvent,
            String partitionKey,
            String expectState,
            Long runAtMs,
            String reason,
            Long nowMs,
            boolean returnRecord) {
        long effectiveNowMs = nowMs == null ? nowMs() : nowMs;
        List<Object> cmd = args("FLOW.REWIND", id, "TO_EVENT", toEvent, "NOW", effectiveNowMs);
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
     * Lists terminal runs ({@code completed}, {@code failed}, or {@code cancelled}) for {@code
     * type} in {@code partitionKey}, ordered by {@code updated_at_ms ASC}.
     *
     * @param type non-blank Flow type name
     * @param state {@code "completed"}, {@code "failed"}, {@code "cancelled"}, {@code "any"}, or
     *     {@code null} for all terminal states
     * @param partitionKey required non-blank partition key
     * @param count maximum records to return ({@code 1..=100}, or {@code 0} for the default 100)
     * @return matching terminal Flow records
     * @throws FlowQueryException if the server rejects the underlying {@code FLOW.QUERY}
     */
    public List<FlowRecord> terminals(String type, String state, String partitionKey, int count) {
        return queryRecords(FlowQueries.terminals(type, state, partitionKey, count));
    }

    /**
     * Lists failed runs for {@code type} in {@code partitionKey}, ordered by {@code updated_at_ms
     * ASC}.
     *
     * @param type non-blank Flow type name
     * @param partitionKey required non-blank partition key
     * @param count maximum records to return ({@code 1..=100}, or {@code 0} for the default 100)
     * @return failed Flow records
     * @throws FlowQueryException if the server rejects the underlying {@code FLOW.QUERY}
     */
    public List<FlowRecord> failures(String type, String partitionKey, int count) {
        return queryRecords(FlowQueries.failures(type, partitionKey, count));
    }

    /**
     * Lists child runs with {@code parent_flow_id = parentFlowId} in {@code partitionKey}, ordered
     * by {@code updated_at_ms DESC}.
     *
     * @param parentFlowId required non-blank parent Flow id
     * @param partitionKey required non-blank partition key
     * @param count maximum records to return ({@code 1..=100}, or {@code 0} for the default 100)
     * @return matching child Flow records
     * @throws FlowQueryException if the server rejects the underlying {@code FLOW.QUERY}
     */
    public List<FlowRecord> byParent(String parentFlowId, String partitionKey, int count) {
        return queryRecords(
                FlowQueries.lineage("parent_flow_id", parentFlowId, partitionKey, count, "DESC"));
    }

    /**
     * Lists runs sharing {@code root_flow_id = rootFlowId} in {@code partitionKey}, ordered by
     * {@code updated_at_ms ASC}.
     *
     * @param rootFlowId required non-blank root Flow id
     * @param partitionKey required non-blank partition key
     * @param count maximum records to return ({@code 1..=100}, or {@code 0} for the default 100)
     * @return matching Flow records in the root tree
     * @throws FlowQueryException if the server rejects the underlying {@code FLOW.QUERY}
     */
    public List<FlowRecord> byRoot(String rootFlowId, String partitionKey, int count) {
        return queryRecords(
                FlowQueries.lineage("root_flow_id", rootFlowId, partitionKey, count, "ASC"));
    }

    /**
     * Lists runs matching {@code correlation_id = correlationId} in {@code partitionKey}, ordered
     * by {@code updated_at_ms DESC}.
     *
     * @param correlationId required non-blank correlation id
     * @param partitionKey required non-blank partition key
     * @param count maximum records to return ({@code 1..=100}, or {@code 0} for the default 100)
     * @return matching correlated Flow records
     * @throws FlowQueryException if the server rejects the underlying {@code FLOW.QUERY}
     */
    public List<FlowRecord> byCorrelation(String correlationId, String partitionKey, int count) {
        return queryRecords(
                FlowQueries.lineage("correlation_id", correlationId, partitionKey, count, "DESC"));
    }

    /**
     * Lists {@code running} runs whose {@code lease_deadline_ms} expired at or before {@code nowMs
     * - olderThanMs} in {@code partitionKey}, ordered by {@code lease_deadline_ms ASC}.
     *
     * @param type non-blank Flow type name
     * @param partitionKey required non-blank partition key
     * @param count maximum records to return ({@code 1..=100}, or {@code 0} for the default 100)
     * @param olderThanMs optional minimum lease expiration age in milliseconds (defaults to {@code
     *     0})
     * @param nowMs optional reference timestamp in milliseconds (defaults to current epoch millis)
     * @return matching stuck Flow records
     * @throws FlowQueryException if the server rejects the underlying {@code FLOW.QUERY}
     */
    public List<FlowRecord> stuck(
            String type, String partitionKey, int count, Long olderThanMs, Long nowMs) {
        long effectiveNow = nowMs == null ? nowMs() : nowMs;
        long effectiveAge = olderThanMs == null ? 0L : olderThanMs;
        return queryRecords(
                FlowQueries.stuck(type, partitionKey, count, effectiveAge, effectiveNow));
    }

    /**
     * Reads durable lifecycle history entries for a Flow via {@code FLOW.HISTORY}.
     *
     * @param id required non-blank Flow id
     * @param partitionKey optional partition key
     * @param count maximum history entries to return (must be positive)
     * @return ordered list of history event entries returned by the server
     */
    public List<Object> history(String id, String partitionKey, int count) {
        return history(
                id, HistoryOptions.builder().partitionKey(partitionKey).count(count).build());
    }

    /**
     * Reads durable lifecycle history entries for a Flow via {@code FLOW.HISTORY} with explicit
     * range, filter, ordering, and payload options.
     *
     * @param id required non-blank Flow id
     * @param options history query options (range bounds, reverse ordering, event/worker filters,
     *     named values, and payload byte cap)
     * @return ordered list of history event entries returned by the server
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

    public Map<String, Object> flowInfo(String type) {
        return Resp.parseKv(command("FLOW.INFO", type));
    }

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

    public Object spawnChildren(SpawnChildrenOptions options) {
        return command(spawnChildrenCommand(options));
    }

    CompletableFuture<Object> spawnChildrenAsyncForWorker(SpawnChildrenOptions options) {
        return commandAsync(spawnChildrenCommand(options));
    }

    /**
     * Reads one of a parent's child groups: each child's status and its decoded result or error,
     * ordered by child id. Returns null when the parent or the group does not exist.
     */
    public ChildGroupResults childResults(
            String parentFlowId, String partitionKey, String groupId) {
        return childResults(parentFlowId, partitionKey, groupId, null);
    }

    public ChildGroupResults childResults(
            String parentFlowId, String partitionKey, String groupId, Long maxBytes) {
        List<Object> cmd = args("FLOW.GET", parentFlowId);
        append(cmd, "PARTITION", partitionKey);
        Object parent = command(cmd);
        return ChildGroupReader.read(this, parent, groupId == null ? "default" : groupId, maxBytes);
    }

    private List<Object> spawnChildrenCommand(SpawnChildrenOptions options) {
        List<Object> cmd =
                args(
                        "FLOW.SPAWN_CHILDREN",
                        options.parentFlowId(),
                        "GROUP",
                        options.groupId(),
                        "WAIT",
                        options.waitMode(),
                        "NOW",
                        options.nowMs() == 0 ? nowMs() : options.nowMs());
        append(cmd, "PARTITION", options.partitionKey());
        append(cmd, "LEASE_TOKEN", options.leaseToken());
        append(cmd, "FENCING", options.fencingToken());
        append(cmd, "WAIT_STATE", options.waitState());
        append(cmd, "SUCCESS", options.success());
        append(cmd, "FAILURE", options.failure());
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
                cmd.add(codec.encode(child.payload()));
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
                cmd.add(codec.encode(child.payload()));
            }
        }
        return cmd;
    }

    public Object installPolicy(String type, FlowPolicyOptions options) {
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
        return command(cmd);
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

    public Map<String, Object> policyGet(String type, String state) {
        List<Object> cmd = args("FLOW.POLICY.GET", type);
        append(cmd, "STATE", state);
        return Resp.parseKv(command(cmd));
    }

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

    public Map<String, Object> effectConfirm(
            String id, String effectKey, EffectStatusOptions options) {
        return effectStatus("FLOW.EFFECT.CONFIRM", id, effectKey, options);
    }

    public Map<String, Object> effectFail(
            String id, String effectKey, EffectStatusOptions options) {
        return effectStatus("FLOW.EFFECT.FAIL", id, effectKey, options);
    }

    public Map<String, Object> effectCompensate(
            String id, String effectKey, EffectStatusOptions options) {
        return effectStatus("FLOW.EFFECT.COMPENSATE", id, effectKey, options);
    }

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
     *     cold_reads_per_second} and {@code top_n}. Each prefix has a row of its own with {@code
     *     prefix}, {@code hot}, {@code cold} and {@code cold_pct}; a map can hold only the last
     *     row, so use {@link #command(Object...)} with {@code FERRICSTORE.HOTNESS} to see them all
     */
    public Map<String, Object> ferricstoreHotness(Object... args) {
        return Resp.parseKv(command(prefix("FERRICSTORE.HOTNESS", args)));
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
        append(cmd, "NOW", options.nowMs() == 0 ? nowMs() : options.nowMs());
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
                        options.limit() == 0 ? 1 : options.limit(),
                        "NOW",
                        options.nowMs() == 0 ? nowMs() : options.nowMs());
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
                    cmd.add(codec.encode(value));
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
        mapped.put("payload", codec.encode(item.payload()));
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
        mapped.put("payload", codec.encode(child.payload()));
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
        values.forEach((name, value) -> encoded.put(name, codec.encode(value)));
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

    private Object recordsOrResponse(Object response) {
        if (response instanceof List<?> list
                && (list.isEmpty()
                        || list.get(0) instanceof Map<?, ?>
                        || list.get(0) instanceof List<?>)) {
            return Resp.records(response, codec);
        }
        return response;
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
        return AsyncFutures.map(commandAsync(cmd), Resp::claimedItems);
    }

    private List<Object> completeManyCommand(CompleteManyOptions options) {
        List<Object> cmd =
                args(
                        "FLOW.COMPLETE_MANY",
                        options.partitionKey() == null ? "MIXED" : options.partitionKey());
        appendEncoded(cmd, "RESULT", codec, options.result());
        appendEncoded(cmd, "PAYLOAD", codec, options.payload());
        append(cmd, "TTL", options.ttlMs());
        append(cmd, "NOW", options.nowMs() == 0 ? nowMs() : options.nowMs());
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
            if (entry instanceof List<?> pair
                    && pair.size() == 2
                    && "error".equalsIgnoreCase(Resp.string(pair.get(0)))) {
                ClaimedItem item =
                        index < items.size() ? items.get(index) : new ClaimedItem("", "", 0L, null);
                failures.add(new CompleteItemFailure(item, Resp.string(pair.get(1))));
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
                options.preferWindowMs());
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

    private static long nowMs() {
        return System.currentTimeMillis();
    }

    private static String defaultState(String state) {
        return state == null || state.isEmpty() ? "queued" : state;
    }
}
