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

The payload is compared byte for byte. `Map.of` with several entries writes them in another order in every process, so the same job can look like another one. Use a record, or [sort the keys](configuration.md#json-that-stays-the-same).

`enqueueMany` stores many jobs with one request. It throws nothing for a job that is refused: the answer has one entry for each, either `ok` or a list of `error` and the reason. A name that is taken counts as refused there, also when the payload is the same.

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

`Outcomes.release(reason)` without a time makes the job ready at once, and the same worker may take it again in the same round, over and over. Give a time when the reason lasts. After 100 releases, or as many as the [policy](retries-and-errors.md#a-policy-for-the-whole-type) says with `maxReleases`, each further one counts as a failed try.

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
- **`virtualThreads()`** runs handlers on virtual threads: right for many jobs that mostly wait for other systems. It needs Java 21 or newer and throws `UnsupportedOperationException` on older ones.
- **`executor(pool)`** runs handlers on a pool of yours. You close it.

A setting does not change the worker you call it on: it gives you a new one.

## Run it

`runOnce(handler)` is for tests, scripts, cron jobs and functions that live for one request. A service opens a **session**, which keeps its threads between rounds, and calls `session.runOnce()` in a loop:

```java
QueueWorker mailer = new QueueClient(client).queue("send-email").worker("mailer-1").concurrency(8);
try (QueueWorkerSession session = mailer.openSession(mail -> "sent")) {
    while (running()) {
        if (session.runOnce().claimed() == 0) {
            Thread.sleep(200); // the worker does not wait for work by itself
        }
    }
}
```

The SDK starts no hidden threads that poll: you decide when to ask. If 200 ms are too long to wait, use a [push subscription](push-subscriptions.md) or a claim with `blockMs`.

- One `runOnce` at a time for each session. For more work at once raise `concurrency`, or open another session.
- `close()` waits up to 30 seconds for the handlers that run, or as long as you say with `close(Duration)`. What is left then comes back when its lease ends. `drain` hands it back at once instead.
- **A native client does not repair a lost connection.** Put the client and the session into an outer loop that makes new ones after a `FerricStoreException`. [Production](production.md#a-whole-worker-service) has the whole program, with a clean stop.

## Work that takes longer than the lease

A queue worker holds each job for 30 seconds and does not extend that by itself. When the time is over, another worker gets the job, and the first one's result is refused with a `StaleLeaseException`. For longer jobs extend the lease from the handler, before it ends:

```java
QueueHandler encode = video -> {
    for (int part = 1; part <= 20; part++) {
        client.extendLease(video.id(), video.leaseToken(), video.fencingToken(),
                120_000, video.partitionKey());
        System.out.println("encoding part " + part); // each part takes less than two minutes
    }
    return Map.of("parts", 20);
};
```

A [workflow worker](workflows.md#the-worker) lets you choose the lease itself.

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

For many at once there are `completeMany`, `retryMany`, `failMany` and `transitionMany`, which send one request. Set `independent(true)`, so one lost lease does not hold up the others, and see [what happens when the first one is refused](troubleshooting.md#failed-to-decode-json-payload).
