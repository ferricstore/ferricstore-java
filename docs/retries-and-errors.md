# Retries and errors

What happens when the work fails, how to change it, and which exceptions the SDK throws.

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.FlowPolicyOptions;
import com.ferricstore.FlowRecord;
import com.ferricstore.JsonCodec;
import com.ferricstore.Outcomes;
import com.ferricstore.Queue;
import com.ferricstore.QueueClient;
import com.ferricstore.QueueWorker;
import com.ferricstore.RetryPolicy;

public class PartnerSync {
    public static void main(String[] args) throws InterruptedException {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            client.installPolicy("sync-partner", FlowPolicyOptions.builder()
                    .retry(new RetryPolicy(5, "exponential", 50L, 60_000L, 0, "failed"))
                    .build());
            Queue partners = new QueueClient(client).queue("sync-partner");
            partners.enqueue("sync-north-post", "north-post");

            QueueWorker worker = partners.worker("sync-1");
            while (!client.get("sync-north-post", null).state().equals("completed")) {
                System.out.println(worker.runOnce(PartnerSync::sync));
                Thread.sleep(100);
            }
        }
    }

    private static Object sync(FlowRecord partner) {
        long failedTries = (Long) partner.raw().get("attempts");
        if (failedTries < 2) {
            throw new IllegalStateException("the partner answered 503");
        }
        return Outcomes.complete("synced after " + failedTries + " failed tries");
    }
}
```

## Say what kind of failure it is

| What happened | Do | Then the Flow |
| --- | --- | --- |
| It may work later: a timeout, a busy service | throw, or return `Outcomes.retry(error)` | waits and is tried again |
| It will never work: a card that does not exist | return `Outcomes.fail(error)` | is `failed` at once |
| Nothing is wrong, but not now: a rate limit | return `new ReleaseOutcome(reason, time)` | comes back at that time, with no try used up |
| Nobody wants it any more | `client.cancel(...)` | is `cancelled` |
| The worker died | nothing | comes back when its lease ends, with no try used up |

Exceptions from a handler are stored with the Flow as `{"message": ..., "type": ...}`. Put nothing secret in a message.

`release` needs ferricstore2 0.2.11 or newer.

## How long it waits

Without a policy a Flow is retried three times, after about 1, 2 and 4 seconds, and then ends as `failed`. A `RetryPolicy` says something else:

```java
RetryPolicy patient = new RetryPolicy(
        10,                 // tries after the first one
        "exponential",      // the wait doubles each time; also "linear" and "fixed"
        2_000L,             // the first wait, in milliseconds
        3_600_000L,         // never wait longer than an hour
        20,                 // vary each wait by up to 20 percent
        "needs-help");      // the state after the last try
```

The variation keeps a thousand Flows that failed together from coming back together. The state after the last try is `failed`, or one of yours, where a person can look.

The failed tries of all states are counted together: with 3 retries, a Flow that failed twice in its first state has one left in the next.

## A policy for the whole type

What all Flows of a type have in common belongs in its **policy**. Set it when your program starts; setting the same policy again changes nothing.

```java
client.installPolicy("ship-order", FlowPolicyOptions.builder()
        .retry(new RetryPolicy(5, "exponential", 2_000L, 60_000L, 20, "needs-help"))
        .retentionTtlMs(Duration.ofDays(30).toMillis()) // keep ended orders for a month
        .build());
```

Rules that you do not name stay as they are. A policy can also say how long a Flow may take in all (`maxActiveMs`), which attributes can be [counted](queries.md#counts-for-a-dashboard), and how often it may be released (`maxReleases`, 100 unless set).

### One at a time, in order

Messages of one conversation have to be handled one after another. Give the state the `fifo` mode, and the conversation as the partition: the next Flow of a partition can be claimed when the one before it is done.

```java
client.installPolicy("chat-message", FlowPolicyOptions.builder()
        .statePolicy("queued", FlowStatePolicy.fifo())
        .build());
```

## Errors the SDK throws

Every one of them is a `FerricStoreException`, so one `catch` in the loop of a worker is enough. What the server refused has a type of its own:

| Exception | It means | Do |
| --- | --- | --- |
| `FlowAlreadyExistsException` | the id is taken | fine if it is your own second try; use `idempotent(true)` |
| `FlowNotFoundException` | there is no such Flow, or it has a partition you did not name | give the same partition as when you made it |
| `StaleLeaseException` | the Flow is not yours any more | drop the work: another worker has it. If it happens often, take a longer lease |
| `FlowWrongStateException` | the Flow is in another state | read it again: somebody moved it first |
| `OverloadedException` | the server is too busy, and nothing was done. A native client has tried twice more by then | wait `retryAfterMs()` and send it again |
| `InvalidCommandException` | the command is not right | correct it; sending it again gives the same |
| `FlowQueryException` | a query is wrong | its message says where, why and [what to write](queries.md#when-a-query-is-refused) |
| `LockHeldException`, `LockNotOwnedException` | another owner has the lock | [Locks](key-value.md#locks) |

`getCause()` is the answer as the server sent it: a `NativeServerException` over TCP, or an `HttpCommandException` over HTTP. A refusal of any other kind is thrown as that answer itself, with the server's text as the message.

Over the native protocol, `NativeProtocolException` reports a lost connection or a local refusal before anything is sent. In particular, the client enforces the server-advertised `limits.max_frame_bytes` (16 MiB by default, including the 24-byte frame header) locally before writing a request: an oversized request throws a `NativeProtocolException` with `delivery() == RequestDelivery.NOT_SENT` and leaves the shared connection open. When a `QueueWorker` or `WorkflowWorker` handler returns an oversized outcome, the worker catches that refusal and fails only the affected Flow instead of dropping the native connection.

```java
Map<String, String> order = Map.of("item", "lamp");
try {
    client.create(CreateOptions.builder("order-1001", "ship-order").payload(order).build());
} catch (FlowAlreadyExistsException taken) {
    System.out.println("this order is under way already");
} catch (OverloadedException busy) {
    System.out.println("try again in " + busy.retryAfterMs() + " ms");
}
```

An asynchronous call fails with the same types, inside the `CompletionException` that `join()` throws.

## No answer: is it safe to send again?

When the connection breaks or a time limit ends, you do not know whether the command ran. Send it again as it was. If the first one did run:

| Command | The second one |
| --- | --- |
| `create` with `idempotent(true)`, `enqueue`, `start` | answers `OK` and changes nothing |
| `create` without it | throws `FlowAlreadyExistsException`: it is there |
| `complete`, `fail`, `retry`, `release`, `transition` with the same tokens | answers `OK` and changes nothing |
| `extendLease` | extends it again |
| `signal` | counts twice, unless it has an `idempotencyKey`. FerricStore may throw a `FlowWrongStateException`: [the first one moved the Flow on](signals.md#what-a-signal-can-do) |
| `cancel` | is refused, because the Flow has ended |
| `claimDue`, `claimJobs` | gives other Flows; what the first one took comes back when its lease ends |
| `startAndClaim`, `step`, `advance` | is refused, and your tokens are lost: let the lease end |
| `valuePut` | stores a second value; a named one stays as it is |
| `effectReserve`, `effectConfirm`, `budgetReserve` with the same key | answers the same |
| everything that reads | reads |

`NativeProtocolException.delivery()` and `HttpTransportException.delivery()` tell whether the request was never sent (`RequestDelivery.NOT_SENT`), or may have arrived (`RequestDelivery.UNKNOWN`).

What cannot be taken back is the work itself, such as a mail that was sent before the worker lost its connection. See [A step can run twice](concepts.md#a-step-can-run-twice).
