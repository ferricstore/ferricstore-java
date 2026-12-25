# Limits, budgets, circuits, approvals and effects

Records that all your workers share, for work that costs money or can do harm: agents that call models, refunds, calls to a partner that breaks easily.

| You want to | Use |
| --- | --- |
| let only so many run at once, such as connections to an old database | a [limit](#limits-only-so-many-at-once) with credits |
| spend no more than so much an hour | a [budget](#budgets-only-so-much-an-hour) |
| leave a service alone while it is down | a [circuit](#circuits-leave-a-service-alone) |
| ask a person first, and keep who said yes | an [approval](#approvals-ask-a-person) |
| do something outside only once, although a worker may crash | an [effect](#effects-do-something-once) |

**The server keeps the books, and your workers act on them.** An approval moves no Flow, and an open circuit stops no claim: the worker asks, and does what the answer says.

A worker that calls a model within a budget:

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.FlowGovernance;
import com.ferricstore.FlowGovernance.BudgetReserveOptions;
import com.ferricstore.JsonCodec;
import com.ferricstore.NativeServerException;
import com.ferricstore.Outcomes;
import com.ferricstore.Queue;
import com.ferricstore.QueueClient;
import java.time.Duration;
import java.util.Map;

public class Answers {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            FlowGovernance governance = client.flowGovernance();
            Queue questions = new QueueClient(client).queue("answer-question");
            questions.enqueue("question-1", "Why is the sky blue?");

            questions.worker("agent-1").runOnce(question -> {
                String call = question.id() + "-" + question.raw().get("attempts");
                try {
                    governance.budgetReserve("llm-tokens", 600, BudgetReserveOptions.builder()
                            .limit(100_000)
                            .windowMs(Duration.ofHours(1).toMillis())
                            .reservationId(call)
                            .build());
                } catch (NativeServerException noBudget) {
                    return Outcomes.retry("no tokens left for this hour");
                }
                String answer = "Scattering."; // call the model here
                governance.budgetCommit("llm-tokens", call, 250, Map.of("model", "small"), null);
                return answer;
            });
            System.out.println(governance.budgetGet("llm-tokens").get("used") + " tokens used");
        }
    }
}
```

A **scope** is your own name for what is counted, such as `llm-tokens` or `refunds`. Texts in the answers are `byte[]`, numbers are `Long`.

A "no", such as an empty budget, is thrown as a `NativeServerException`. **FerricStore 0.12.26 sends it in a form this SDK cannot read over the native protocol:** you get a `NativeProtocolException`, and the connection is closed, so you have to connect again. ferricstore2 does not have this problem.

## Limits: only so many at once

**One worker process** needs none of this: `concurrency(5)` on a [worker](queue-workers.md) runs five at once.

**One at a time, in order,** is a policy: a `fifo` state hands out one Flow of each partition at a time, see [One at a time, in order](retries-and-errors.md#one-at-a-time-in-order).

**For many processes together** there are limits with credits. A process leases some credits for a while, spends one for each thing it starts, and gives it back at the end. The credits of a process that dies come back when its lease ends.

```java
FlowGovernance governance = client.flowGovernance();
governance.limitLease("old-database", 0, 2, 60_000, 10L, null); // two of ten, for a minute
Map<String, Object> spent = governance.limitSpend("old-database", 0, 1, null);
List<String> used = ((List<?>) spent.get("reservation_ids")).stream()
        .map(id -> new String((byte[]) id, StandardCharsets.UTF_8))
        .toList();
System.out.println("connected to the old database"); // do the work here
governance.limitRelease("old-database", 0, used, null);
```

The second argument is the number of your process, from 0 and below the server's number of shards. Give every process its own.

The server can also hold claims back by itself, with a `running` limit in the policy of a type. **This SDK has no option for that limit yet.** If you set it over [HTTP](https://github.com/ferricstore/ferricstore2) or with another SDK, workers in Java are held to it too: a claim gets all it asks for or is refused, so claim one Flow at a time. A claim with `blockMs(0)` waits for its turn in place of being refused.

## Budgets: only so much an hour

Counting afterwards is too late when ten workers call at the same time. So set aside what a call may cost (`budgetReserve`), make the call, and say what it did cost (`budgetCommit`). What was set aside and not used is free again. If you did not make the call, give it back (`budgetRelease`).

- The unit is yours: tokens, cents, text messages.
- The first use of a budget says how large it is, with `limit` and `windowMs`.
- Take a `reservationId` that is the same when you try again: a second time reserves nothing more.
- When there is not enough left, the exception's `retryAfterMs()` says when the budget starts anew.

## Circuits: leave a service alone

When a partner is down, a hundred workers that keep calling make it worse. The worker that notices opens the circuit, and the others look at it before they call:

```java
FlowGovernance governance = client.flowGovernance();
Map<String, Object> cards = governance.circuitGet("card-provider");
boolean leaveAlone = cards != null
        && "open".equals(new String((byte[]) cards.get("status"), StandardCharsets.UTF_8))
        && (Long) cards.get("opened_at_ms") + (Long) cards.get("open_ms") > System.currentTimeMillis();
if (!leaveAlone) {
    try {
        System.out.println("calling the card provider");
        governance.circuitClose("card-provider", null);
    } catch (IllegalStateException failed) {
        governance.circuitOpen("card-provider",
                FlowGovernance.CircuitOpenOptions.builder().openMs(60_000).build());
    }
}
```

The server does not watch your calls. It keeps the circuit, and the rules you give with it, such as `failureThreshold`, so that every worker reads the same ones. The status stays `open` until somebody closes the circuit, so compare the time as above.

## Approvals: ask a person

For a step that needs a yes or no, with a record of who decided and why:

```java
FlowGovernance governance = client.flowGovernance();
governance.approvalRequest("refund-7",
        FlowGovernance.ApprovalRequestOptions.builder("order-1001", "refunds")
                .reason("140 EUR, the parcel was lost")
                .requestedBy("refund-worker")
                .assignees(List.of("ann", "bob"))
                .timeoutMs(Duration.ofDays(1).toMillis())
                .build());
```

1. A handler asks, and moves the Flow to a waiting state that no worker claims.
2. A page of yours shows `approvalList` with the status `pending`.
3. When somebody decides, call `approvalApprove` or `approvalReject`, and [signal](signals.md) the Flow so it goes on.

The first decision counts; a second one is refused. The server notes the name of the person and does not check that they may decide: that is your page's job. When the time is up, the approval still reads `pending` until somebody tries to decide, and then `expired`. So compare `expires_at_ms` with the time when you show it.

## Effects: do something once

A worker charges a card and crashes before it can say so. The next worker cannot know. An **effect** is a note beside the Flow that says what you are about to do:

```java
for (FlowRecord order : client.claimDue(
        ClaimDueOptions.builder("ship-order", "w1").state("paid").partitionKey("ANY").build())) {
    Map<String, Object> charge = client.effectReserve(order.id(), "charge", "payment",
            EffectReserveOptions.builder(order.leaseToken(), order.fencingToken())
                    .partitionKey(order.partitionKey())
                    .operationDigest("40.00 EUR")
                    .idempotencyKey(order.id() + "-charge")
                    .build());
    if ("reserved".equals(new String((byte[]) charge.get("decision"), StandardCharsets.UTF_8))) {
        System.out.println("charge the card now, with the key " + order.id() + "-charge");
        client.effectConfirm(order.id(), "charge", EffectStatusOptions.builder()
                .partitionKey(order.partitionKey())
                .lease(order.leaseToken(), order.fencingToken())
                .externalId("ch_9") // what the provider calls it
                .build());
    } else {
        System.out.println("somebody got this far: ask the provider before you charge");
    }
}
```

- `reserved` means you are the first: do it.
- `already_reserved` means an earlier try got this far. If its `status` is `confirmed`, it was done. Otherwise ask the other system, or call it again with the same idempotency key.
- End it with `effectConfirm`, `effectFail` or `effectCompensate`. One outcome is final.
- The `idempotencyKey` is required by the server, although the builder lets you leave it out.

If the other system takes an idempotency key, a [durable step](workflows.md#do-a-thing-once-durable-steps) does the same with less code. Effects are for systems that take none, and for an audit: `ledger` lists everything that was decided about a Flow's effects.
