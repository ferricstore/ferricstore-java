# Queue workers

A queue is for work with one step: send a mail, resize a picture, call a partner. Web requests put jobs in and return at once, and workers take them out, on this machine or on others. For work with several steps use a [workflow](workflows.md).

```java
import com.ferricstore.CreateItem;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.Queue;
import com.ferricstore.QueueClient;
import com.ferricstore.QueueWorkerResult;
import java.util.List;
import java.util.Map;

public class Photos {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            Queue photos = new QueueClient(client).queue("resize-photo");
            photos.enqueueMany(List.of(
                    new CreateItem("photo-1", Map.of("file", "beach.jpg", "width", 640)),
                    new CreateItem("photo-2", Map.of("file", "forest.jpg", "width", 640)),
                    new CreateItem("photo-3", Map.of("file", "town.jpg", "width", 640))));

            QueueWorkerResult done = photos.worker("resizer-1").concurrency(3).runOnce(photo -> {
                Map<?, ?> wish = photo.payloadAs(Map.class);
                return Map.of("file", wish.get("width") + "-" + wish.get("file"));
            });
            System.out.println(done.completed() + " photos resized");
        }
    }
}
```

## Put jobs in

`enqueue(id, payload)` stores one job before it returns. Build the id from what the job is about: then putting the same job in twice makes one job. A used id with *another* payload is refused with "flow idempotency conflict".

The payload is compared byte for byte, and `JsonCodec` writes the same data [always the same](configuration.md#json-that-stays-the-same).

`enqueueMany` stores many jobs with one request. It throws nothing for a job that is refused: the answer has one entry for each, either `ok` or a list of `error` and the reason. A name that is taken by the same job answers `ok`, and by a job with another payload it is refused.

For a start time, a priority, a partition or attributes, create the job yourself. A queue is nothing but a type and the state `queued`:

```java
client.create(CreateOptions.builder("reminder-1001", "send-email")
        .state("queued")
        .payload(Map.of("to", "ann@example.com"))
        .runAtMs(System.currentTimeMillis() + Duration.ofDays(1).toMillis())
        .priority(1)
        .idempotent(true)
        .build());
```

## Write the handler

| The handler | Then the job |
| --- | --- |
| returns something | is `completed`, with that as its result |
| returns `null` | is `completed` without a result |
| throws an exception | is tried again after a wait; the message is kept as its error |
| returns `Outcomes.retry(error)` | the same, without an exception |
| returns `Outcomes.fail(error)` | is `failed` at once, because another try would not help |
| returns `new ReleaseOutcome(reason, time)` | goes back to the queue until that time, with no try used up |

A job can run twice, for example when a worker crashes after the work and before its answer. So write the handler such that a second run does no harm. The easiest way is an idempotency key for the other system, made from `job.id()`.

A result that the codec cannot store, or an outcome whose encoded frame exceeds the server-advertised `limits.max_frame_bytes` (16 MiB by default), ends only that job as `failed`: the work was done, doing it again would end the same way, and the native connection stays open for other jobs.

`Outcomes.release(reason)` without a time makes the job ready at once. This round leaves it alone, and the next one may take it again. Give a time when the reason lasts. After 100 releases, or as many as the [policy](retries-and-errors.md#a-policy-for-the-whole-type) says with `maxReleases`, each further one counts as a failed try.

## Choose the settings

```java
QueueWorker encoder = new QueueClient(client)
        .queue("encode-video")
        .worker("encoder-1") // another name for each process
        .concurrency(4)      // at the same time
        .batchSize(100);     // at most in one runOnce
```

- **`concurrency`** is how many jobs run at the same time. The worker claims only as many as it can start, so nothing waits in your process while its lease runs out. The default is 1.
- **`batchSize`** is how many jobs one `runOnce` handles at most. The default is 100.
- **`blockMs`** is how long `runOnce` waits at the server when there is no job. Without it, it returns at once.
- **`leaseMs`** is how soon another worker gets the job after a crash. The default is 30,000.
- **`virtualThreads()`** runs handlers on virtual threads: right for many jobs that mostly wait for other systems. It needs Java 21 or newer and throws `UnsupportedOperationException` on older ones.
- **`executor(pool)`** runs handlers on a pool of yours. You close it.

A setting does not change the worker you call it on: it gives you a new one.

## Run it

`runOnce(handler)` is for tests, scripts, cron jobs and functions that live for one request. A service opens a **session**, which keeps its threads between rounds, and calls `session.runOnce()` in a loop:

```java
QueueWorker mailer = new QueueClient(client).queue("send-email").worker("mailer-1")
        .concurrency(8)
        .blockMs(5_000); // a new job is there at once, and an empty queue costs next to nothing
try (QueueWorkerSession session = mailer.openSession(mail -> "sent")) {
    while (running()) {
        session.runOnce();
    }
}
```

The SDK starts no hidden threads that poll: you decide when to ask.

- One `runOnce` at a time for each session. For more work at once raise `concurrency`, or open another session.
- `close()` waits up to 30 seconds for the handlers that run, or as long as you say with `close(Duration)`. What is left then comes back when its lease ends. `drain` hands it back at once instead.
- When the connection is lost, `runOnce` throws a `FerricStoreException`, and the next one connects again. [Production](production.md#a-whole-worker-service) has the whole program, with a clean stop.

## Work that takes longer than the lease

A handler may take as long as it needs. The worker renews the lease each time a third of it has gone, and stops when the handler ends or the process dies. So `leaseMs` is only about the crash:

```java
QueueWorker encoder = new QueueClient(client)
        .queue("encode-video")
        .worker("encoder-1")
        .leaseMs(60_000); // after a crash another worker begins within a minute
encoder.runOnce(video -> {
    Thread.sleep(Duration.ofMinutes(20).toMillis()); // still ours
    return "encoded";
});
```

A handler that hangs keeps its job, too. Give its calls to other systems a time limit, or turn the renewal off with `leaseRenewal(false)`: then another worker gets the job when the lease ends, and what the first one answers is refused with a `StaleLeaseException`.

## Jobs with a partition

A worker sees only jobs that were made without a partition key. For the others name one, or take all:

```java
QueueWorker all = new QueueClient(client).queue("encode-video").worker("encoder-1")
        .partitionKey("ANY");
```

## Take the work you are quick with first

A worker that has something loaded, such as a model on a GPU, can take jobs for it first. Put the model in the partition key, and say what is loaded now. This needs ferricstore2 0.2.12 or newer.

```java
AtomicReference<String> loaded = new AtomicReference<>("model:small");
QueueWorker painter = new QueueClient(client).queue("paint").worker("gpu-1")
        .partitionKey("ANY")
        .preferPartitions(() -> List.of(loaded.get()))
        .preferWindowMs(60_000);
```

- The worker asks for the list before each claim. You can also give a fixed list, the best first.
- When the preferred partitions have nothing due, it takes the oldest of the others.
- A higher priority still goes first.
- No job waits for ever: it is not passed over for a preferred one that became due `preferWindowMs` or more after it. The default is 60,000.
- At most 16 partitions, and only ones the worker takes from, so use `partitionKey("ANY")`.

Against an older server the client throws a `ClaimPreferenceUnsupportedException` over the native protocol; over HTTP the server refuses the claim.

### Automatic partition assignment with worker pools

With `ferricstore2` 0.2.18 or newer, opt a worker into a **worker pool** (`workerPool`) so the server distributes partitions across live workers via rendezvous hashing and feeds the worker's assigned slice into `preferPartitions` automatically:

```java
WorkerPoolOptions pool = WorkerPoolOptions
        .builder("paint", List.of("model-a", "model-b", "model-c", "model-d"))
        .ttlMs(30_000)
        .build();
QueueWorker painter = new QueueClient(client).queue("paint").worker("gpu-1")
        .partitionKey("ANY")
        .workerPool(pool);
```

- Worker heartbeats are off by default: workers without `workerPool` send zero heartbeat commands.
- `workerPool` cannot be combined with explicit `preferPartitions`.
- Omit `.worker(...)` on `WorkerPoolOptions` to assign each worker instance a unique pool member name automatically, so multiple workers sharing the same `WorkerPoolOptions` divide partitions cleanly.
- On session open, the worker sends an initial `FLOW.WORKER_HEARTBEAT` (failing fast with `WorkerHeartbeatUnsupportedException` on older servers), repeats every `ttlMs / 3`, keeps prior partitions while `settling` is `true`, and sends `FLOW.WORKER_LEAVE` on close or drain after finishing or releasing held Flows.
- Inspect live pool members directly with `client.listWorkers("paint")`, or call `client.workerHeartbeat(...)` and `client.workerLeave(...)` for custom loops.

## Automatic temporary-login renewal

When a client connects with a self-renewable [temporary login](production.md#temporary-logins) (`ACL ISSUE ... MAX ...`), `QueueWorker` automatically renews the login in the background with zero extra configuration.

- Clients authenticated as `default` or without a username send zero extra commands. Static ACL users and fixed-lifetime logins (issued without `MAX`) disable renewal silently after the initial probe.
- Renewal timing is anchored to `System.nanoTime()` and calibrated from server timestamps (HTTP `Date` headers or claimed Flow lease deadlines), so host wall-clock skew cannot delay renewal.
- When `expiresAtMs >= maxExpiresAtMs` on the server clock (or the login is revoked/expired), the session enters graceful drain: it stops claiming new jobs, hands back unstarted jobs, lets running handlers finish cleanly, sets `session.isDraining()` to `true`, and invokes `onLoginExpiring` once:

```java
AtomicBoolean stopping = new AtomicBoolean();
try (QueueWorkerSession session = new QueueClient(client)
        .queue("send-email")
        .worker("mailer-1")
        .blockMs(5_000)
        .onLoginExpiring(event -> {
            System.out.println("draining " + event.username() + ": " + event.reason());
            stopping.set(true);
        })
        .openSession(mail -> "sent")) {
    while (running() && !stopping.get() && !session.isDraining()) {
        session.runOnce();
    }
}
```

## Do it without a worker

`claimDue` gives you the Flows with their payloads, and `claimJobs` only what you need to report about them, which is quicker. You then extend, complete and retry them yourself:

```java
for (ClaimedItem mail : client.claimJobs(
        ClaimDueOptions.builder("send-email", "mailer-1").limit(100).build())) {
    client.complete(CompleteOptions.builder(mail.id(), mail.leaseToken(), mail.fencingToken())
            .partitionKey(mail.partitionKey())
            .build());
}
```

For many at once there are `completeMany`, `retryMany`, `failMany` and `transitionMany`, which send one request. Set `independent(true)`, so one lost lease does not hold up the others. The answer has one entry for each Flow, and for a refused one a list of `error` and the reason.
