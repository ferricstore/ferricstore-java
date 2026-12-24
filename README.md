# FerricStore Java SDK

Java 17+ SDK for FerricStore and FerricFlow. Java 21+ applications may opt into virtual-thread workers.

FerricFlow is an explicit durable state-machine layer over FerricStore. Your application runs normal Java code. FerricFlow stores workflow state, leases, retry data, named values, history, signals, and terminal status.

```text
FLOW.CREATE -> FLOW.CLAIM_DUE -> handler -> FLOW.TRANSITION / COMPLETE / FAIL / RETRY
```

## Modules

- `io.github.ferricstore:ferricstore-java` - framework-neutral core SDK and native-protocol command helpers.
- `io.github.ferricstore:ferricstore-spring-boot-starter` - Spring Boot auto-configuration.
- `io.github.ferricstore:ferricstore-spring-statemachine` - optional Spring Statemachine adapter for workflow graph validation.
- `ferricstore-examples` - compile-checked example programs.

## Maven

Artifacts are published under the FerricStore GitHub organization namespace. Java packages remain under `com.ferricstore`.

```xml
<dependency>
  <groupId>io.github.ferricstore</groupId>
  <artifactId>ferricstore-java</artifactId>
  <version>0.9.0</version>
</dependency>
```

Spring Boot:

```xml
<dependency>
  <groupId>io.github.ferricstore</groupId>
  <artifactId>ferricstore-spring-boot-starter</artifactId>
  <version>0.9.0</version>
</dependency>
```

Optional Spring Statemachine adapter:

```xml
<dependency>
  <groupId>io.github.ferricstore</groupId>
  <artifactId>ferricstore-spring-statemachine</artifactId>
  <version>0.9.0</version>
</dependency>
```

## TCP/TLS And HTTP/HTTPS

The command API is transport-independent. The URL selects the network layer:

```java
FerricStoreClient tcp = FerricStoreClient.connect(
    "ferric://127.0.0.1:6388", new JsonCodec());

HttpTransportOptions http = HttpTransportOptions.builder()
    .username("lambda-user")
    .password(System.getenv("FERRICSTORE_PASSWORD"))
    .maxConcurrentRequests(100)
    .maxPendingRequests(1000)
    .compact(true)
    .build();
FerricStoreClient https = FerricStoreClient.connect(
    "https://gateway.example", new JsonCodec(), http);
```

HTTP also supports bearer tokens and custom headers. It uses Java 17's persistent `HttpClient`, defaults to HTTP/1.1, and sends an entire SDK pipeline in one HTTP request. `.compact(true)` selects FerricStore's binary MessagePack envelope, avoiding JSON Base64 expansion; the default remains binary-safe JSON for compatibility with older HTTP gateways. Redirects are followed by default and authentication headers are preserved, including across origins, so deployments that allow redirects must trust every redirect target. API gateways should use `307` or `308` when the redirected request must remain a `POST`; normal HTTP semantics may change `301`, `302`, or `303` to `GET`. Set `.redirects(HttpClient.Redirect.NEVER)` when redirects are not acceptable.

For a private native CA, build an `SSLContext` and pass it through `NativeTransportOptions.builder().sslContext(context)`. The equivalent HTTPS option is available on `HttpTransportOptions`.

Most commands work unchanged on both transports. HTTP supports blocking list operations and `XREAD`/`XREADGROUP` as long-lived single requests; the SDK extends the request deadline by each finite blocking timeout and disables its default deadline for an explicit infinite wait. Native TCP/TLS is required for connection-affine transactions, Pub/Sub subscriptions, `FETCH_OR_COMPUTE*`, and session-control commands. HTTP rejects those commands before sending a request; authentication is supplied in HTTP headers rather than with `AUTH`. Publishing ordinary Pub/Sub messages remains available over HTTP.

Every command is also available through a framework-neutral `CompletableFuture`
API on Java 17 and newer:

```java
CompletableFuture<Object> first = client.commandAsync("GET", "first");
CompletableFuture<Object> second = client.commandAsync("GET", "second");

CompletableFuture.allOf(first, second).join();
Object firstValue = first.join();
Object secondValue = second.join();

CompletableFuture<List<Object>> batch = client.pipelineAsync(List.of(
    List.of("GET", "first"),
    List.of("GET", "second")));
```

Native TCP/TLS sends concurrent calls over one multiplexed connection. Each
frame carries a request ID and lane ID; the dedicated reader correlates
out-of-order responses without one waiting thread per request. HTTP/HTTPS uses
`HttpClient.sendAsync` and asynchronously queues callers behind the configured
`maxConcurrentRequests` limit. `maxPendingRequests` bounds overload queues for
both transports and fails excess work before it can consume unbounded memory.
The existing synchronous methods remain
available and wait on the same asynchronous transport foundation.

`pipeline` and `pipelineAsync` send the commands as ordered batches and return
the answers in the same order: one HTTP request, or on native TCP/TLS one
request for up to 1,024 commands, or fewer when they would not fit the server's
frame limit. A refused command does not stop the ones after it in its batch; the
pipeline then throws the first refusal. On native TCP/TLS, `pipeline` sends a
command that waits on the server, such as a claim with `BLOCK`, by itself. Use
`thenApplyAsync`/`thenComposeAsync` with an application executor when a
completion performs blocking or expensive application work.

Run the complete HTTP-compatible integration surface through a real TLS
listener with ACL authentication using:

```bash
FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d \
  scripts/run-http-integration.sh
```

The runner creates a private CA, verifies that unauthenticated access and a
restricted user's forbidden `SET` are rejected, and supplies
`FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD`, and `FERRICSTORE_CA_FILE`.
It also drives 1,024 operation rounds across 32 concurrent callers through one
shared HTTP client, checks response correlation and atomic updates, and proves
that 16 blocking requests are simultaneously in flight at the server.
Connection-affine tests remain in the native integration job.

## Local FerricStore

```bash
docker compose up -d ferricstore
```

Default URL:

```text
ferric://127.0.0.1:6388
```

## Durable Queue

```java
try (FerricStoreClient client = FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
    Queue queue = new QueueClient(client).queue("email");

    queue.enqueue("email-1", Map.of("template", "welcome", "userId", "user-1"));

    QueueWorkerResult result = queue.worker("email-worker-1")
        .batchSize(256)
        .concurrency(128)
        .runOnce(job -> {
            System.out.println(job.id() + " " + job.payload());
            return Map.of("sent", true);
        });
}
```

The low-level client provides both synchronous and `CompletableFuture` command APIs. Worker concurrency is handled at the worker layer: each poll claims and processes waves of at most `concurrency` leases until it reaches `batchSize` or no immediately claimable work remains. This preserves batch throughput without holding leases that are only waiting for a local executor slot. The worker then writes complete, retry, fail, or transition commands back to FerricStore. Java 17 uses a bounded platform-thread pool. On Java 21+, `.virtualThreads()` selects virtual threads and still respects the configured `concurrency` limit; on Java 17 it fails clearly instead of silently changing behavior. Any application—not only Spring—may pass an application-owned `ExecutorService` with `.executor(...)`; the SDK never closes a supplied executor.

For Lambda or another one-shot invocation, use `runOnce(...)` as above. For a long-running service, keep the execution resources alive across polls with a session while retaining control of scheduling and shutdown:

```java
QueueWorker worker = queue.worker("email-worker-1")
    .batchSize(256)
    .concurrency(128);

try (QueueWorkerSession session = worker.openSession(job -> sendEmail(job))) {
    while (!stopping.get()) {
        QueueWorkerResult result = session.runOnce();
        if (result.claimed() == 0) {
            Thread.sleep(50);
        }
    }
}
```

A session permits one active `runOnce` call, reuses its executor across calls, and drains an active batch for up to 30 seconds on `close()`. Use `close(Duration)` for an explicit bound. Timeout cancellation and Java interruption are best effort; FerricStore lease and fencing tokens remain the authority that rejects stale completion after ownership changes. The SDK does not create a background scheduler, Reactor runtime, or global thread pool.

### Preferring partitions

A worker that is quicker with some work than with other, such as a GPU worker with a model loaded, can take that work first (`ferricstore2` 0.2.12 or newer):

```java
QueueWorker worker = queue.worker("gpu-worker-1")
    .partitionKey("ANY")
    .preferPartitions(() -> loadedModels()) // "model:llama", ...
    .preferWindowMs(60_000);
```

`preferPartitions` takes a list, best first, or a `Supplier` the worker asks before each claim. A claim that is already waiting on the server keeps the list it was sent with.

- When the preferred partitions have no due Flow, the claim takes the oldest of the others.
- A preference orders Flows of one priority; a higher priority still goes first.
- No Flow is passed over for one that fell due `preferWindowMs` or more after it. The server's default is 60,000.
- A claim prefers at most 16 partitions, and only ones it takes from: use `partitionKey("ANY")`, or list them in `ClaimDueOptions.partitionKeys`. The server refuses others. An empty list prefers nothing.

Queue and workflow workers take both options, and so does `ClaimDueOptions` for `claimDue`, `claimJobs`, `reclaim`, `completeAndClaim` and `openPushSubscription`. An older server gets no claim that prefers: over the native protocol the client throws `ClaimPreferenceUnsupportedException`, and over HTTP the server refuses it.

### Shutting down

`close()` leaves the Flows it cancels to their leases, which must run out first. With `ferricstore2` 0.2.11 or newer, `drain` hands them back instead, with no attempt spent. Call it from another thread, such as a shutdown hook:

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    stopping.set(true);
    WorkerDrainResult result = session.drain(Duration.ofSeconds(25), "deploy");
}));
```

Nothing more is claimed. Claimed Flows whose handler has not started are released at once, and running handlers may finish. When the time is up, those handlers are interrupted and their Flows released too; what such a handler still returns is ignored. The session is closed afterwards.

A handler that cannot do its Flow now can hand it back itself with `return Outcomes.release("wrong model")`, or with `new ReleaseOutcome(reason, runAtMs)` to delay the next claim. `FlowPolicyOptions.builder().maxReleases(...)` (100 unless set) limits how often: a release past it counts as a retry.

## Large Payloads

Payloads up to the request limit work like small ones. Reads return a payload
inline up to 64 KiB and the server keeps larger ones on disk; a claim fetches
those by reference in one extra request per batch, so queue workers and
workflow handlers always get the whole payload:

```java
com.ferricstore.Queue docs = new QueueClient(client).queue("index-documents");

// About 500 KB of text.
docs.enqueue("doc-1", Map.of("name", "handbook.txt", "body", handbookText));

docs.worker("indexer-1").runOnce(job -> {
    Map<?, ?> doc = (Map<?, ?>) job.payload(); // the whole document
    return Map.of("words", ((String) doc.get("body")).split(" ").length);
});
```

Outside a worker, a read names a large payload's reference in `payloadRef()`
(with `payloadSize()` and `payloadOmitted()` when the read asked for the
payload), and `valueMGet` reads it:

```java
FlowRecord record = client.get("doc-1", null);
if (record.payload() == null && record.payloadRef() != null) {
    Object doc = client.valueMGet(List.of(record.payloadRef()), 16L * 1024 * 1024).get(0);
}
```

A claim that sets `payloadMaxBytes` keeps its limit, and larger payloads stay
omitted. Keep data beyond the request limit in object storage and pass a
reference. `LargePayloadsExample` is the complete program: a queue, a
two-state workflow and a read by reference.

## Explicit Workflow

```java
try (FerricStoreClient client = FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
    Workflow order = new WorkflowClient(client).workflow("order", "created");

    order.state("created", ctx -> {
        chargeCard(ctx.payload());
        return Outcomes.transition("charged");
    });

    order.state("charged", ctx -> {
        sendReceipt(ctx.id());
        return Outcomes.complete(Map.of("ok", true));
    });

    order.start("order-1", Map.of("amount", 42, "userId", "user-1"));
    order.worker("order-worker-1", List.of("created", "charged"))
        .batchSize(128)
        .concurrency(64)
        .runOnce();
}
```

### Durable workflow steps

`advance()` changes only the logical workflow state. It reads the flow ID,
partition, current `runState`, lease token, and fencing token from the claimed
job and returns the renewed claim:

```java
ClaimedItem warning = client.advance(job, "schedule_warning");
```

`step()` runs an operation, journals its stored result, advances the state, and
returns both values:

```java
DurableStepResult<ChargeReceipt> charged = client.step(
    job,
    "charge-customer:v1",
    () -> stripe.charge(
        150,
        job.id() + ":charge-customer:v1"),
    "schedule_warning",
    ChargeReceipt.class);

job = charged.job();
ChargeReceipt receipt = charged.result();
```

The step name is its stable replay identity and must not change across retries.
If FerricStore already committed that name, the SDK returns the stored result
without running the closure again. External providers still need a stable
idempotency key: a process can stop after the provider succeeds but before the
journal commit reaches FerricStore.

Inside a workflow handler, `WorkflowContext` retains each refreshed claim, so
the next outcome automatically uses the new lease and fencing token:

```java
order.state("charge", ctx -> {
    ChargeReceipt receipt = ctx.step(
        "charge-customer:v1",
        () -> stripe.charge(
            150,
            ctx.id() + ":charge-customer:v1"),
        "schedule_warning",
        ChargeReceipt.class);
    return Outcomes.complete(receipt);
});
```

The untyped overload returns the codec-normalized stored representation as
`Object`. Pass a result class for type-safe first-run and replay behavior, or a
`DurableResultDecoder<T>` for parameterized/custom result types. `Void.class`
supports durable operations with no value. A non-`Void` step must return a
non-null result; this keeps a stored empty string or empty byte array distinct
from an intentionally valueless operation.

Framework-neutral asynchronous handlers use `CompletionStage` and do not
require Reactor:

```java
order.stateAsync("charge", ctx ->
    ctx.stepAsync(
            "charge-customer:v1",
            () -> stripe.chargeAsync(
                150,
                ctx.id() + ":charge-customer:v1"),
            "schedule_warning",
            ChargeReceipt.class)
        .thenApply(Outcomes::complete));

CompletableFuture<Integer> handled = order
    .worker("order-worker-1", List.of("charge"))
    .partitionKey("tenant-1")
    .runOnceAsync(applicationExecutor);
```

`runOnceAsync` requires an executor that dispatches work instead of running it
inline. The SDK rejects direct executors before claiming any workflow because
inline execution can block the native protocol response reader. The default
worker executor and ordinary `ExecutorService` implementations are suitable.

Only one durable mutation may be active on a `WorkflowContext`. A second one is
rejected before its closure runs. Cancelling, timing out, or externally
completing an in-flight context mutation invalidates that claim because the
commit outcome may be unknown; recover or reclaim the workflow instead of using
the stale context. `completeOnTimeout(...)` cannot fabricate a durable result
and therefore completes with a recovery-required failure instead of the supplied
fallback value.

An explicit durable-step closure executor must dispatch work asynchronously.
Direct executors and saturated caller-runs policies are rejected before the user
closure executes, preventing application code from running on a native response
reader or HTTP completion thread.

A timer, signal, approval, or scheduled transition should return an outcome
that persists the waiting state and releases the current claim. No worker is
held while the workflow waits. When the condition makes it runnable, any worker
can claim a fresh lease and continue. The deprecated low-level
`continueStep()`/`stepContinue()` methods remain temporarily available for
migration; new code should use `advance()` or `step()`.

Handlers return explicit outcomes:

- `Outcomes.transition("next_state")`
- `Outcomes.complete(result)`
- `Outcomes.retry(error)`
- `Outcomes.release(reason)` (hands the Flow back with no attempt spent; `ferricstore2` 0.2.11+)
- `Outcomes.fail(error)`
- `Outcomes.waitForChildren(children, waitState, success, failure)` (see below)

FerricFlow does not replay Java handler code. Workers claim durable state, run normal Java code, then write the next state through the FerricFlow API.

### Fan-out and fan-in

A handler returns `waitForChildren` to create child Flows and park the parent
in one fenced command. The parent waits in `waitState` without a lease or a
worker. FerricStore moves it to `success` once the group resolves, or to
`failure` at the first failed child (unless `onChildFailed` is `"ignore"`).
The handler for the success state reads every child's status and result with
`ctx.childResults(groupId)`:

```java
image.state("received", ctx -> WaitForChildrenOutcome.builder(
        List.of(
            new ChildSpec(ctx.id() + ":small", "resize", Map.of("size", "small")),
            new ChildSpec(ctx.id() + ":large", "resize", Map.of("size", "large"))),
        "waiting_for_resizes", "resized", "resize_failed")
    .groupId("resizes")
    .build());

image.state("resized", ctx -> {
    ChildGroupResults resizes = ctx.childResults("resizes");
    List<?> results = resizes.children().stream().map(ChildResult::result).toList();
    return Outcomes.complete(Map.of("resizes", results));
});
```

Return `waitForChildren` rather than calling `spawnChildren` and then
transitioning: a fast child can finish before the transition commits.
`waitMode` is `"all"` (the default) or `"any"`. Children are ordered by id, and
each one's `status` is `running`, `completed`, `failed`, or `cancelled`.
`client.childResults(parentId, partitionKey, groupId)` reads a group from
outside a handler and returns null when it does not exist. Fan-in needs
FerricStore 0.11.19 or newer. `FanoutExample` is the complete program.

## Spring Statemachine Adapter

The optional Spring Statemachine module uses Spring Statemachine for graph validation only. FerricStore remains the only persistence layer for workflow state, leases, retries, history, and terminal status.

```java
FerricFlowStateMachine graph = FerricFlowStateMachine.builder(orderStateMachineFactory).build();

Workflow order = new WorkflowClient(client).workflow("order", "created")
    .state("created", ctx -> graph.apply(ctx, "CHARGE"))
    .state("charged", ctx -> graph.apply(ctx, "COMPLETE", Map.of("ok", true)));

order.worker("order-worker-1", List.of("created", "charged"))
    .concurrency(64)
    .runOnce();
```

Spring Statemachine actions and guards can still use FerricStore APIs through message headers:

```java
action(context -> {
    FerricStoreClient store = FerricStoreStateMachineContext.client(context);
    WorkflowContext workflow = FerricStoreStateMachineContext.workflowContext(context);
    store.kv().set("order:" + workflow.id(), Map.of("charged", true));
});
```

The adapter restores the Spring machine from `WorkflowContext.state()` on every job and writes the result back through FerricFlow outcomes. Do not configure Spring Statemachine persistence as the source of truth for these workflows.

With Spring Boot, define one `StateMachineFactory<String, String>` bean and include both the starter and statemachine adapter; the starter exposes a `FerricFlowStateMachine` bean for DI.

## Low-Level Flow Commands

Durable rewind reason attribution requires FerricStore OSS `0.11.19` or newer.
Older supported servers still perform the rewind state transition, but do not
persist the reason reference.

```java
client.create(CreateOptions.builder("order-1", "order")
    .state("created")
    .payload(Map.of("amount", 42))
    .idempotent(true)
    .build());

List<FlowRecord> jobs = client.claimDue(ClaimDueOptions.builder("order", "worker-1")
    .state("created")
    .payload(true)
    .leaseMs(30_000)
    .limit(10)
    .build());

for (FlowRecord job : jobs) {
    client.transition(TransitionOptions.builder(job.id(), job.state(), "charged", job.leaseToken(), job.fencingToken())
        .partitionKey(job.partitionKey())
        .build());
}

List<ClaimedItem> compactJobs = client.claimJobs(ClaimDueOptions.builder("order", "worker-1")
    .state("charged")
    .limit(10)
    .build());

for (ClaimedItem job : compactJobs) {
    client.complete(CompleteOptions.builder(job.id(), job.leaseToken(), job.fencingToken())
        .partitionKey(job.partitionKey())
        .build());
}
```

Use `claimDue` when handlers need hydrated workflow records and payloads. Use `claimJobs` when a worker only needs id, partition, lease token, and fencing token for a write such as complete, retry, or fail.

Named values are supported by create, transition, complete, fail, cancel, their supported
batch variants, and child creation. FerricStore OSS retry and retry-many operations do not mutate
named values; the Java client rejects retry value additions, references, drops, and overrides
before sending a request. Retry attribute and state-metadata mutations remain supported.

## Flow Queries

`client.flowQuery` (and `flowQueryAsync`) runs one bounded FQL1 query with `FLOW.QUERY` and returns
the server's result map. Both FerricStore 0.10+ and `ferricstore2` answer it. Values go in as named
parameters: `@name` in the query, `name` in the map.

```java
Map<String, Object> result = client.flowQuery(
    "FROM runs WHERE partition_key = @partition AND type = @type AND state = @state "
        + "ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS (run_id, state, updated_at_ms)",
    Map.of("partition", "tenant-a", "type", "order", "state", "failed"));

for (Object row : (List<?>) result.get("records")) {
    Map<?, ?> record = (Map<?, ?>) row;
    System.out.println(text(record.get("id")) + " " + text(record.get("state"))); // run_id is "id" here
}

static String text(Object value) {
    return value instanceof byte[] bytes
        ? new String(bytes, StandardCharsets.UTF_8)
        : String.valueOf(value);
}
```

The result is as the server sent it: numbers are `Long`, and texts are `byte[]` over TCP. The
ready-made queries below return decoded `FlowRecord`s instead.

FQL1 has four kinds of query, and it is not SQL: there is no `SELECT`, `OR`, `NOT`, `<`, `>` or `!=`.

| To read | Write |
| --- | --- |
| one Flow | `FROM runs WHERE partition_key = @p AND run_id = @id RETURN RECORD` |
| a page of Flows | `FROM runs WHERE partition_key = @p AND state = @s ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS` |
| how many Flows | `FROM runs WHERE partition_key = @p AND state = @s RETURN COUNT` |
| one Flow's events | `FROM events WHERE run_id = @id AND partition_key = @p ORDER BY event_id ASC LIMIT 50 RETURN RECORDS` |

A count is in `result`: `((Map<?, ?>) result.get("result")).get("value")`. For the next page, send the
same query and parameters with the cursor of the last one:

```java
String base = "FROM runs WHERE partition_key = @partition ORDER BY updated_at_ms DESC LIMIT 25 ";
Map<String, Object> page = client.flowQuery(base + "RETURN RECORDS", Map.of("partition", "tenant-a"));
while (true) {
    handle((List<?>) page.get("records"));
    Map<?, ?> next = (Map<?, ?>) page.get("page");
    if (!Boolean.TRUE.equals(next.get("has_more"))) {
        break;
    }
    page = client.flowQuery(
        base + "CURSOR @cursor RETURN RECORDS",
        Map.of("partition", "tenant-a", "cursor", next.get("cursor")));
}
```

A cursor lasts five minutes and may not outlive a server restart; start again from the first page then.

### Common mistakes

| Mistake | Write instead |
| --- | --- |
| no `partition_key` in a page or a count | exactly one `partition_key = @p`; `IN` and `BETWEEN` do not count |
| reading a Flow made with a partition key by `run_id` alone | add `partition_key = @p`: without it the answer is no record, not an error |
| `attr.region`, `attributes.region` | `attribute.region` or `attribute['region']` |
| `ORDER BY state`, `ORDER BY run_at_ms` | 1 or 2 of `created_at_ms`, `updated_at_ms`, `next_run_at_ms`, `lease_deadline_ms`, `priority`, `attempts`, `version`, `max_active_ms` |
| `ORDER BY updated_at_ms` | `ORDER BY updated_at_ms DESC`: `ASC` or `DESC` is required |
| `LIMIT @n`, `LIMIT 500` | a number from 1 to 100, written in the query |
| `CURSOR 'fqc1_...'` | `CURSOR @cursor`, only on the query that gave it |
| `updated_at_ms > @t` | `updated_at_ms BETWEEN @from AND @to` (both ends in) or `FROM @from TO @to` (end out) |
| `state = "failed"` | `state = 'failed'`, or a parameter |
| `priority = @n` with `"5"` | an `int` or a `long`: a number field takes no text |

### Query errors

A refused query throws `FlowQueryException`. Its message has everything the server said:

```text
ERR FQL1 query shape is not supported [unsupported_query_shape] at line 1, column 77, byte 77 — LIMIT
at the reported position must be a literal integer, not a parameter or keyword. Hint: Write a literal
integer between 1 and 100 directly in the query (for example, LIMIT 25).
```

`code()`, `detail()`, `hint()`, `position()` (all counted from 1) and `context()` give the parts, for
example the fields a query may use. `getCause()` is the server's answer as it came over TCP or HTTP.

`list`, `terminals`, `failures`, `byParent`, `byRoot`, `byCorrelation` and `stuck` are ready-made
queries that return `FlowRecord`s. They throw the same exception.

## Flow History

`client.history` reads what happened to one Flow with `FLOW.HISTORY`:

```java
List<Object> latest = client.history("order-1", HistoryOptions.builder()
    .partitionKey("tenant-a")
    .count(50)
    .reverse(true)
    .build());
```

Each entry is an event id (`<milliseconds>-<version>`) and its fields. Without `reverse` the newest
`count` events come oldest first. `fromEvent`/`toEvent`, `fromMs`/`toMs` and `fromVersion`/`toVersion`
bound the range, both ends in; `event` and `worker` filter it; `values(true)` adds the values, each up
to `payloadMaxBytes`. For chosen fields or cursors use `FROM events` in a query.

## An Embedded Node

`ferricstore2` runs as a child process, with no server to install. It serves the Flow commands only,
not the key-value ones. The SDK has no launcher of its own; start the binary and read its port:

```java
Process node = new ProcessBuilder("ferricstore2", "--host", "127.0.0.1", "--port", "0",
        "--data-dir", "/var/lib/my-app/flows", "--stop-with-stdin", "true")
    .redirectError(ProcessBuilder.Redirect.INHERIT)
    .start();
String ready = node.inputReader().readLine(); // READY port=53124 shards=8
String port = ready.replaceFirst("^READY port=(\\d+).*", "$1");

try (FerricStoreClient client = FerricStoreClient.connect("ferric://127.0.0.1:" + port)) {
    // ...
}
node.getOutputStream().close(); // the node stops when its standard input closes
node.waitFor();
```

With `--stop-with-stdin true` the node also stops if your process dies.

## Errors

Every error extends `FerricStoreException`. What the server refused is thrown as its own type:

| Exception | The server refused because |
| --- | --- |
| `FlowAlreadyExistsException` | a Flow with that id exists |
| `FlowNotFoundException` | there is no such Flow |
| `StaleLeaseException` | the claim is no longer yours |
| `FlowWrongStateException` | the Flow is in another state |
| `LockHeldException` | another owner holds the lock |
| `LockNotOwnedException` | the lock is gone or another owner's |
| `OverloadedException` | it is too busy; `retryAfterMs()` says how long to wait, when known |
| `InvalidCommandException` | the command's syntax or number of arguments is wrong |
| `FlowQueryException` | an FQL1 query is wrong; the message says where, why and [how to fix it](#query-errors) |

`getCause()` is the server's answer, a `NativeServerException` over TCP or an `HttpCommandException`
over HTTP, with its status or code and whether it is safe to try again. A refusal of any other kind
is thrown as that answer itself. An asynchronous call fails with the same types, inside a
`CompletionException` from `join()`.

```java
try {
    client.complete(CompleteOptions.builder(id, leaseToken, fencingToken).build());
} catch (StaleLeaseException lost) {
    // Another worker has the Flow now.
}
```

## FerricStore KV And Data Structures

The same client exposes typed helpers for FerricStore's Redis-compatible store commands:

```java
client.kv().set("user:1", Map.of("name", "Ada"), 60_000L, false);
Object user = client.kv().get("user:1");

client.hash().hset("user:1:profile", Map.of("email", "ada@example.com"));
client.lists().lpush("jobs", Map.of("id", "job-1"));
client.sets().sadd("seen-users", "user:1");
client.zset().zadd("leaderboard", List.of(new ZAddMember(42, "user:1")));
client.stream().xadd("events", "*", Map.of("type", "created", "id", "user:1"));
client.json().set("user:1:json", "$", Map.of("name", "Ada"));
client.bloom().add("seen-filter", "user:1");
```

Available helpers: `kv`, `hash`, `lists`, `sets`, `zset`, `stream`, `bitmap`, `hyperloglog`, `geo`, `json`, `bloom`, `cuckoo`, `cms`, `topk`, and `tdigest`.

The `json` helper stores and retrieves complete JSON documents through FerricStore's built-in string commands. Its supported path is `$`; FerricStore OSS does not expose RedisJSON path-mutation commands.

Use `client.command(...)` for commands that do not have a typed helper yet or for connection-state flows.

## Spring Boot

The starter contributes `Codec`, `FerricStoreClient`, `QueueClient`, and `WorkflowClient` beans when you have not defined your own.

```yaml
ferricstore:
  url: https://gateway.example
  codec: json
  http:
    username: lambda-user
    password: ${FERRICSTORE_PASSWORD}
    max-concurrent-requests: 100
    max-pending-requests: 1000
    compact: true
  native:
    max-pending-requests: 1024
```

The starter accepts bearer authentication, Basic username/password, custom headers, timeouts, request/response limits, redirect policy, compact MessagePack, and bounded concurrency under `ferricstore.http`. Native in-flight work is bounded under `ferricstore.native`. Plain Java applications use the same transport options directly; Spring is optional.

## Examples

Compile-checked examples live under `ferricstore-examples/src/main/java/com/ferricstore/examples`:

- `DurableQueueExample`
- `OrderWorkflowExample`
- `FanoutExample`
- `SignalsExample`
- `ValueRefsExample`
- `StoreUsageExample`
- `LargePayloadsExample`

## Development

```bash
mise install
mise run test
mise run test:java17
mise run coverage
```

Coverage is enforced during `verify`: the core SDK must retain at least 80%
line and 60% branch coverage. HTML reports are generated under each library
module's `target/site/jacoco/` directory.

Run integration tests:

```bash
docker compose up -d ferricstore
scripts/wait-for-ferricstore.sh
mise run integration:java17
mise run integration:java21
docker compose down -v

# Authenticated TLS HTTP integration using the pinned Docker image
mise run integration:http:java17
mise run integration:http:java21

# Required before release: Java 17/21 native and HTTP against the current OSS image
FERRICSTORE_CANDIDATE_IMAGE=ferricstore-sdk-integration:local \
  mise run integration:candidate
```

Both Java 17 and Java 21 execute the identical full command and shared-client
concurrency suites. The native integration also includes a blocked-lane test
proving that unrelated lanes continue on the same TCP connection.

Run the real-server KV benchmark with `mise run benchmark:tcp` or
`mise run benchmark:http`. Run the 10,000-flow state-machine benchmark with
`mise run benchmark:workflow:tcp` or `mise run benchmark:workflow:http`. The
workload definitions, reproducibility rules, and diagnostic baselines are in
[docs/benchmark.md](docs/benchmark.md).

Generate API docs:

```bash
mise exec -- mvn -B -DskipTests javadoc:aggregate
rsync -a --delete target/reports/apidocs/ docs/api/
```

## Design Notes

The Java SDK borrows useful ergonomics from Temporal Java, Restate Java/Kotlin, DBOS Java/Spring, and the FerricStore Python SDK, but the runtime model is FerricFlow's explicit state machine:

- workflow progress is stored as state transitions, not as a replayed Java stack;
- current state, lease owner, retry data, history, values, and next claimable state are workflow data;
- the same flow can be processed by services in different languages over native TCP/TLS or stateless HTTP/HTTPS;
- Spring support is auto-configuration, not instrumentation of business methods.

See [docs/design.md](docs/design.md) and [docs/python-parity.md](docs/python-parity.md).
