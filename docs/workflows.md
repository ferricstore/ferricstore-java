# Workflows and states

A workflow is for work with several steps that can each fail or wait: an order that is paid, packed and shipped; a sign-up that waits for a mail to be confirmed; an agent that thinks, calls a tool and thinks again. You write one handler for each state. The server remembers where every Flow is, through crashes, deploys and days of waiting.

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.Outcomes;
import com.ferricstore.Workflow;
import com.ferricstore.WorkflowClient;
import com.ferricstore.WorkflowWorker;
import java.util.List;
import java.util.Map;

public class Orders {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            Workflow order = new WorkflowClient(client).workflow("order", "created");

            order.state("created", ctx -> {
                String receipt = ctx.step(
                        "charge:v1", () -> chargeCard(ctx.id()), "charged", String.class);
                return Outcomes.transition("packing", Map.of("receipt", receipt));
            });
            order.state("charged", ctx -> // only when something failed right after the charge
                    Outcomes.transition("packing", ctx.payload()));
            order.state("packing", ctx -> {
                System.out.println("packing " + ctx.id() + ", " + ctx.payload());
                return Outcomes.complete(Map.of("tracking", "NP-771"));
            });

            order.start("order-2001", Map.of("items", List.of("lamp"), "amount", 42));

            WorkflowWorker worker = order.worker("shop-1", null).concurrency(4);
            while (worker.runOnce() > 0) {
                System.out.println("one round done");
            }
            System.out.println(client.get("order-2001", null).state());
        }
    }

    private static String chargeCard(String orderId) {
        return "receipt for " + orderId; // give the card provider orderId + "-charge" as its key
    }
}
```

FerricFlow, the part of the server that does this, never runs your code and never replays it. Between two states there is no Java stack that waits. So a handler for one state can be in this program, and the one for the next state in a Go service or in another version of yours.

## Name the states

A state says what has to happen next. There is nothing to declare: a state exists because a Flow is in it. Make one state for each step that can fail or wait by itself. `running`, `completed`, `failed` and `cancelled` belong to the server, so do not use them as names.

`workflow("order", "created")` says in which state a new Flow starts, and `start(id, payload)` makes one. Starting the same Flow twice is fine and makes one, as long as the payload is [the same](configuration.md#json-that-stays-the-same). For a partition, a start time or attributes use `client.create` with the same type and state.

## Say what comes next

A handler gets a `WorkflowContext` with the Flow, and returns one of these:

| Return | Then the Flow |
| --- | --- |
| `Outcomes.transition("packing")` | waits in that state for the next claim, with the same payload |
| `Outcomes.transition("packing", payload)` | the same, with a new payload |
| `Outcomes.complete(result)` | is `completed` |
| `Outcomes.retry(error)` | is tried again in the same state after a wait |
| `Outcomes.fail(error)` | is `failed` |
| `Outcomes.release(reason)` | goes back to the queue with no try used up |
| `Outcomes.waitForChildren(...)` | [starts children](children.md) and waits for them |

An exception means `retry`. `null` says nothing about what comes next, so the Flow ends as `failed`: this is a mistake, which [the checker](check.md) finds.

To continue later, use the constructor, which takes a time:

```java
Workflow trial = new WorkflowClient(client).workflow("free-trial", "started");
trial.state("started", ctx -> new TransitionOutcome("remind", null,
        System.currentTimeMillis() + Duration.ofDays(12).toMillis(), null));
trial.state("remind", ctx -> {
    sendEmail(String.valueOf(ctx.payload()));
    return Outcomes.complete("reminded");
});
```

To wait for a person or a webhook, move the Flow to a state that no worker claims, and [signal](signals.md) it. No worker is busy while a Flow waits.

## Do a thing once: durable steps

A handler can run twice, for example when the worker crashes after charging a card. A **step** stores the result of a piece of work with the Flow, so it is not done again:

```java
Workflow order = new WorkflowClient(client).workflow("order", "created");
WorkflowHandler pack = ctx -> Outcomes.transition("packing");
order.state("created", ctx -> {
    String receipt = ctx.step("charge:v1", () -> "receipt-" + ctx.id(), "charged", String.class);
    System.out.println("charged: " + receipt);
    return pack.handle(ctx);
});
order.state("charged", pack);
```

- The first time, the work is done, its result is stored, and the Flow moves to `charged`, all of it before `step` returns. When the result is there already, the work is skipped and you get the stored result.
- The Flow is now in `charged`. When something fails after the step, or the worker crashes, it is tried again **from there**, so register a handler for that state too.
- The name `charge:v1` is how the server finds the result. Do not change it for work that is under way; when the step does something else, call it `charge:v2`.
- Between the work and the storing there is a small gap in which a worker can crash. So give the other system the same idempotency key every time.
- A step must return something other than `null`. For work without a result pass `Void.class`.
- One step at a time in a handler. A second one while the first still runs is refused.

For a result that a class cannot name, such as `List<Receipt>`, pass a `DurableResultDecoder`. For a step that takes long, pass how long to hold the Flow:

```java
DurableStepOptions tenMinutes = DurableStepOptions.builder().leaseMs(600_000).build();
WorkflowHandler encode = ctx -> Outcomes.complete(ctx.step(
        "encode:v1", () -> "s3://videos/" + ctx.id(), "encoded", String.class, tenMinutes));
```

`ctx.advance("next")` moves the Flow on without storing a result, and the handler goes on with the next step at once.

When the connection breaks in the middle of a step, nobody knows whether its result was stored. The step then throws a `DurableMutationOutcomeUnknownException`. Let it out of the handler: the lease ends, and the next claim finds out.

## The worker

```java
Workflow order = new WorkflowClient(client).workflow("order", "created");
order.state("created", ctx -> Outcomes.transition("packing"));
order.state("packing", ctx -> Outcomes.complete("shipped"));

WorkflowWorker shop = order.worker("shop-1", List.of("created", "packing"))
        .concurrency(8)    // Flows at the same time
        .blockMs(5_000);   // wait at the server when there is nothing to do
```

- `null` for the states means every state that has a handler by now. Different processes can work on different states.
- **When a worker dies**, its Flow comes to the next worker that claims, also to one that asked for another state. That worker runs the handler of the state the Flow is **in**. When it does not work on that state, it puts the Flow back, and a worker that does takes it.
- **`leaseMs`** is how long a Flow is held, 30,000 unless you set it. The worker renews it for as long as the handler runs, so it only says how soon another worker takes over after a crash. `leaseRenewal(false)` turns that off.
- One `runOnce()` goes through the states in their order, takes up to `batchSize` Flows of each (100 by default), and returns how many it handled.
- **`blockMs`** is how long `runOnce()` waits when no state has anything. Without it `runOnce()` returns 0 at once, so pause then.
- A handler that returns `null`, a value the codec cannot store, or an outcome whose encoded frame exceeds the server-advertised `limits.max_frame_bytes` (16 MiB by default), ends only that Flow as `failed` without dropping the native connection, since another try would end the same way.
- A service opens a session with `openSession()`, as with [queue workers](queue-workers.md#run-it). Concurrency, virtual threads, partitions, preferences (`preferPartitions`, `preferStates`, `preferWindowMs`), opt-in [worker pools](queue-workers.md#automatic-partition-assignment-with-worker-pools), and automatic [temporary-login self-renewal](production.md#temporary-logins) (`onLoginExpiring` and `session.isDraining()`) work the same there, including in `runOnceAsync`.

### Prefer states in a multi-state worker

With `ferricstore2` 0.2.18 or newer, a workflow worker that serves several states can prefer the ones it currently has warm resources for (`preferStates`), falling back to its other states when the preferred ones have nothing due:

```java
Workflow page = new WorkflowClient(client).workflow("page", "letter");
page.state("letter", ctx -> Outcomes.complete("lettered"));
page.state("draw", ctx -> Outcomes.complete("drawn"));

WorkflowWorker artist = page.worker("artist-1", List.of("letter", "draw"))
        .partitionKey("ANY")
        .preferStates(List.of("draw"))
        .preferWindowMs(60_000);
```

- When combined with `preferPartitions` or `workerPool`, the partition ranks first and the state second, and the product of preferred partitions and preferred states is bounded to 64 (assigned pool partitions are sliced to `min(16, 64 / max(1, preferStates.size()))`).
- `running` and `any` are refused, and `reclaim` / `reclaimJobs` do not accept `preferStates`.

```java
AtomicBoolean stopping = new AtomicBoolean();
Workflow order = new WorkflowClient(client).workflow("ship-order", "paid");
order.state("paid", ctx -> Outcomes.complete("shipped"));
try (WorkflowWorkerSession session = order.worker("shipper-1", null)
        .blockMs(5_000)
        .onLoginExpiring(event -> stopping.set(true))
        .openSession()) {
    while (running() && !stopping.get() && !session.isDraining()) {
        session.runOnce();
    }
}
```

## Without blocking threads

When your handlers call other systems through `CompletableFuture`, register them with `stateAsync`:

```java
Workflow order = new WorkflowClient(client).workflow("order", "created");
order.stateAsync("created", ctx -> ctx
        .stepAsync("charge:v1",
                () -> CompletableFuture.supplyAsync(() -> "receipt-" + ctx.id()),
                "charged", String.class)
        .thenApply(Outcomes::complete));

ExecutorService pool = Executors.newFixedThreadPool(4);
CompletableFuture<Integer> handled = order.worker("shop-1", null).runOnceAsync(pool);
handled.join();
pool.shutdown();
```

The executor must hand work to other threads. One that runs it in the calling thread is refused, because it could stop the thread that reads the server's answers.

Do not cancel the future of a step or give it a time limit: nobody could then say whether the step was stored, and the Flow is lost for this handler.

## Rules from a Spring state machine

If the rules about which event is allowed in which state are complicated, let [Spring Statemachine](spring-statemachine.md) hold them.
