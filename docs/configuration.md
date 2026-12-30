# Connecting and configuring

One client is enough for a program. It is thread-safe, and every thread's commands go over the same connection. Open it when the program starts, and close it at the end.

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import java.nio.charset.StandardCharsets;

public class Connect {
    public static void main(String[] args) {
        String url = System.getenv().getOrDefault("FERRICSTORE_URL", "ferric://127.0.0.1:6388");
        try (FerricStoreClient client = FerricStoreClient.connect(url, new JsonCodec())) {
            byte[] answer = (byte[]) client.ping();
            System.out.println(new String(answer, StandardCharsets.UTF_8));
        }
    }
}
```

## The address

| Address | It means |
| --- | --- |
| `ferric://host:6388` | the native protocol: the quickest, and the one with push subscriptions |
| `ferrics://host:6388` | the same over TLS |
| `ferric://alice:secret@host:6388` | signed in as the user `alice` |
| `https://host` | ordinary web requests, for a network where nothing else gets through, or for functions that live for one request |

Use TLS as soon as the server is on another machine. Take the password from the environment, not from your source code. Characters such as `@` or `/` in a password must be [percent-encoded](https://en.wikipedia.org/wiki/Percent-encoding) in an address.

The port without one in the address is 6388 for `ferric://` and `ferrics://`.

For short-lived, scoped worker credentials (`ferricstore2` 0.2.17+), see [Temporary logins](production.md#temporary-logins). Any `QueueWorker`, `WorkflowWorker`, or `FlowPushSubscription` opened on a client using a self-renewable temporary login renews it automatically over both native TCP/TLS and HTTP/HTTPS, using server-calibrated monotonic timing to stay immune to host clock skew.

## Codecs

A codec turns your objects into the bytes the server stores, and back. It is used for payloads, results, errors and named values.

| Codec | It stores | You get back |
| --- | --- | --- |
| `new JsonCodec()` | maps, lists, records and classes as JSON | maps, lists, texts and numbers; your own class with `payloadAs(Order.class)` |
| `new StringCodec()` | the text of the value; a map, a list, an array or a record as JSON text | `String` |
| `new RawCodec()`, the one you get when you name none | bytes as they are, and everything else as text, as above | `byte[]` |

**Take `JsonCodec` unless you have a reason not to.** With the others you get text or bytes back and have to read them yourself. Programs in other languages that share the Flows read the same JSON.

When `StringCodec` or `RawCodec` encodes a map, list, array or record as JSON text, it sorts map keys, auto-registers any Jackson modules on the classpath, writes `java.time` values as ISO-8601 JSON strings, and unwraps `Optional` (including `OptionalInt`, `OptionalLong` and `OptionalDouble`, or `null` when empty) even without extra Jackson modules. If such a value contains an object Jackson cannot serialize, it throws `FerricStoreException` instead of falling back to `toString()`.

`JsonCodec` uses Jackson. For dates and other modules give it your own mapper:

```java
ObjectMapper mapper = new ObjectMapper();
mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
FerricStoreClient orders =
        FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec(mapper));
```

For another format, such as Protobuf, or to compress large values, implement `Codec`. Every program that works on the same Flows needs the same one.

### JSON that stays the same

When you send the same Flow twice, the server knows it by its bytes. `JsonCodec` writes the entries of a map in the order of their keys, so the same data always gives the same bytes. A mapper of your own decides that itself: enable `SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS`, or the second try is refused with "flow idempotency conflict".

## The native protocol

| Setting | Default | It means |
| --- | --- | --- |
| `sslContext` | the certificates of the Java runtime | which certificates to trust for `ferrics://`, and a client certificate |
| `maxPendingRequests` | 1,024 | how many commands may wait for their answer. One more fails at once and is not sent |

```java
NativeTransportOptions options = NativeTransportOptions.builder()
        .sslContext(SSLContext.getDefault()) // one with your own certificate authority
        .maxPendingRequests(4_096)
        .build();
FerricStoreClient orders =
        FerricStoreClient.connect("ferrics://flows.example.com:6388", new JsonCodec(), options);
```

When the connection is lost, the commands that were on their way throw a `NativeProtocolException`, and the next command connects again. A server that announces its restart costs you nothing: the client moves over before the old connection ends.

When the connection opens, the server advertises its largest request frame (`limits.max_frame_bytes`, 16 MiB by default). The client enforces that limit (including the 24-byte frame header) locally before sending: an oversized command is refused with a `NativeProtocolException` whose `delivery()` is `RequestDelivery.NOT_SENT`, and the shared native connection stays open for other commands. In a `QueueWorker` or `WorkflowWorker`, an outcome whose encoded frame exceeds the limit fails only the affected Flow instead of dropping the connection or stopping sibling work.

## HTTP

```java
HttpTransportOptions options = HttpTransportOptions.builder()
        .username("orders-worker")
        .password(System.getenv("FERRICSTORE_PASSWORD"))
        .requestTimeout(Duration.ofSeconds(5))
        .redirects(HttpClient.Redirect.NEVER)
        .build();
FerricStoreClient orders =
        FerricStoreClient.connect("https://flows.example.com", new JsonCodec(), options);
```

| Setting | Default | It means |
| --- | --- | --- |
| `username`, `password` | none | sign in as this user. Refused over `http://` unless you allow it |
| `bearerToken` | none | sign in with a token, for a gateway that checks one |
| `header`, `headers` | none | more headers, such as a tenant's name |
| `connectTimeout` | 10 seconds | how long opening a connection may take |
| `requestTimeout` | 30 seconds | how long to wait for an answer. A command that waits on the server gets that time on top, and one that waits without end has no limit |
| `maxRequestBytes` | 1 MiB | the largest request. The server has a limit too |
| `maxResponseBytes` | 16 MiB | the largest answer |
| `maxBatchItems` | 1,000 | how many commands a pipeline may have |
| `maxConcurrentRequests` | 100 | how many requests at the same time; more of them wait |
| `maxPendingRequests` | 1,000 | how many may wait. One more fails at once |
| `redirects` | `ALWAYS` | whether to follow them |
| `preferredVersion` | HTTP/1.1 | `ferricstore2` serves HTTP/1.1; set HTTP/2 only behind a gateway that speaks it |
| `sslContext` | the certificates of the Java runtime | which certificates to trust |
| `httpClient` | none | a `java.net.http.HttpClient` of yours, for example with a proxy. Its own settings count then |
| `compact` | `false` | `true` sends MessagePack in place of JSON, which is smaller for bytes and large payloads |
| `allowInsecureBasicAuthentication` | `false` | `true` lets a password travel over `http://`: only on your own machine |

**HTTP always needs a user**; without one the server answers `unauthenticated`. A new ferricstore2 node takes `default` with any password. To try that on your own machine set `allowInsecureBasicAuthentication(true)` too.

**Your credentials follow a redirect, also to another host.** Set `NEVER` when you do not trust every place the address can send you to. A gateway that redirects should answer 307 or 308: with 301, 302 or 303 the request may turn into a `GET` and lose its body.

What HTTP cannot do is refused before anything is sent: push subscriptions and commands about the connection itself. Claims that wait (`blockMs`) work.

## Without waiting: the `Async` methods

A program can have many commands on the way at the same time without a thread for each. These methods return a `CompletableFuture`:

| Method | What it sends |
| --- | --- |
| `commandAsync(...)` | any command, by its name. The answer is not decoded: texts are `byte[]` |
| `pipelineAsync(...)` | many commands in one request |
| `flowQueryAsync(...)` | a [query](queries.md) |
| `stepAsync(...)`, `advanceAsync(...)` | a [durable step](workflows.md#do-a-thing-once-durable-steps) |
| `completeAndClaimAsync(...)` | the results of one batch, and the claim for the next |
| `runOnceAsync(...)` of a workflow worker | one [round of work](workflows.md#without-blocking-threads) |

```java
CompletableFuture<Object> first = client.commandAsync("FLOW.GET", "order-1001");
CompletableFuture<Object> second = client.commandAsync("FLOW.GET", "order-1002");
CompletableFuture.allOf(first, second).join();
System.out.println(first.join() == null ? "missing" : "found");
```

Over the native protocol they share one connection, and a slow answer does not hold up the others. Over HTTP each is a request of its own, and more than `maxConcurrentRequests` wait their turn.

A failure arrives as a `CompletionException` with the real one as its cause. For work that takes long or blocks, continue with `thenApplyAsync` and an executor of yours, because `thenApply` can run in the thread that reads the server's answers.

## Many commands in one request

`createMany`, `completeMany`, `retryMany`, `failMany` and `transitionMany` send many Flows with one request. For other commands there is a pipeline:

```java
List<Object> answers = client.pipeline(List.of(
        List.of("FLOW.GET", "order-1001"),
        List.of("FLOW.GET", "order-1002")));
```

The commands run in their order, and the answers come in the same order, not decoded. A refused command does not stop the ones after it, and the pipeline then throws the first refusal. Over the native protocol a request holds up to 1,024 commands, and no more than the server takes in one frame; a longer pipeline is divided. A command that waits on the server, such as a claim with `blockMs`, is sent by itself.
