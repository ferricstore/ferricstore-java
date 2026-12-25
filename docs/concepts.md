# Concepts

What the words mean and how they fit together. Read it when the [quickstart](quickstart.md) ran and you want to build something of your own.

The server remembers pieces of work and hands them out. It does not run your code, and it does not replay it. A workflow is not a function that starts again from the top after a crash: it is a record that moves from state to state when a worker says so. What was moved stays moved.

One Flow, by hand, with everything this page talks about:

```java
import com.ferricstore.ClaimDueOptions;
import com.ferricstore.CompleteOptions;
import com.ferricstore.CreateOptions;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.FlowRecord;
import com.ferricstore.JsonCodec;
import com.ferricstore.TransitionOptions;
import java.util.List;
import java.util.Map;

public class OneOrder {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            client.create(CreateOptions.builder("order-1001", "ship-order") // id and type
                    .state("paid")
                    .partitionKey("customer-7")
                    .payload(Map.of("items", List.of("lamp")))
                    .idempotent(true)
                    .build());

            FlowRecord order = claim(client, "paid");
            System.out.println("pack " + order.payload()
                    + ", failed before: " + order.raw().get("attempts") + " times");
            client.transition(TransitionOptions.builder(order.id(), "running", "packed",
                            order.leaseToken(), order.fencingToken())
                    .partitionKey(order.partitionKey())
                    .build());

            order = claim(client, "packed");
            client.complete(CompleteOptions.builder(
                            order.id(), order.leaseToken(), order.fencingToken())
                    .partitionKey(order.partitionKey())
                    .result(Map.of("tracking", "NP-771"))
                    .build());
            System.out.println(client.get("order-1001", "customer-7").state());
        }
    }

    private static FlowRecord claim(FerricStoreClient client, String state) {
        return client.claimDue(ClaimDueOptions.builder("ship-order", "shipper-1")
                        .state(state)
                        .partitionKey("customer-7")
                        .leaseMs(60_000)
                        .build())
                .get(0);
    }
}
```

Run it once: the second time the order is completed already, and there is nothing to claim.

Most programs leave the claiming and reporting to a [queue worker](queue-workers.md) or a [workflow](workflows.md). They do the same as this program does.

## Flow

One piece of work: one order, one mail, one document. It has

- an **id** you choose. Take one that says what the work is, such as `order-1001`. Then a request that arrives twice cannot start the work twice;
- a **type**, such as `ship-order`. Workers ask for work by type, and a [policy](retries-and-errors.md#a-policy-for-the-whole-type) holds for a type;
- a **state**, which says what has to happen next;
- a **payload**, the input, and at the end a **result** or an **error**;
- a **history** of every change.

## State

A state names the step a Flow is waiting for. You choose the names, and there is nothing to declare first. An order may go `paid`, `packed`, `shipped`:

```text
create ──► paid ──► packed ──► shipped ──► completed
           ▲  │
           └──┘                            or failed, or cancelled
        after a wait
```

While a worker has the Flow, its state is `running`, and its *run state* says which step that is. That is why the program above moves the order from `"running"` to `"packed"`.

`completed`, `failed` and `cancelled` are ends. Nobody can claim the Flow any more, but it can be [rewound](history.md#going-back-to-an-earlier-state).

One state for each step that can fail or wait by itself is a good size. Two things that must be repeated together belong in one state.

## Claim and lease

A worker **claims** Flows: "give me orders that are `paid`". What it gets is its own for the time of a **lease**, 30 seconds unless it asks for another time.

If the worker crashes, nobody has to notice. The lease ends, and the next claim takes the Flow. While a handler runs, the workers of this SDK [renew](queue-workers.md#work-that-takes-longer-than-the-lease) the lease.

## Lease token and fencing token

The two proofs that a worker holds a Flow. Every command about a claimed Flow needs both. After the lease has ended and another worker has the Flow, the old tokens are refused with a `StaleLeaseException`, so a worker that was only slow cannot overwrite the work of the next one.

The fencing token is a number that goes up with every claim. A database that remembers the highest one it saw can refuse a write from a worker that is behind.

## Attempts

How often the work was tried and failed, which is 0 at the first try. A handler that throws, or says `retry`, adds one. The Flow then waits, a little longer each time, and after three retries it ends as `failed`; a [policy](retries-and-errors.md#how-long-it-waits) changes these numbers. A worker that crashed adds nothing to it. In a handler it is `job.raw().get("attempts")`, a `Long`.

## Priority

0 (the default), 1 or 2. Due Flows with a higher priority are claimed first. Use it for the few urgent ones, not to sort everything.

## Partition

A group that a Flow belongs to, such as a customer or a tenant. It is optional. Use one when

- you want to ask questions about the group: a [query](queries.md) looks into one partition;
- workers should take the work of one group, or [prefer](queue-workers.md#take-the-work-you-are-quick-with-first) some;
- the work of a group has to be done [one by one, in order](retries-and-errors.md#one-at-a-time-in-order);
- users of the server may see only their own group.

The partition is then part of the Flow's name: every command about it must say it, and the same id in two partitions is two Flows. This is the most common surprise:

- `client.get("order-1001", null)` finds nothing when the order was made with a partition key.
- A claim without a partition key sees only Flows that were made without one. Say `partitionKey("ANY")` to take all.

## Where to put data

| Put it in | When | Example |
| --- | --- | --- |
| the payload | it is the input of the work | the lines of the order |
| a [named value](payloads-and-values.md#named-values) | one step makes it and a later one needs it | the receipt, a scan of 40 MB |
| an attribute | you want to find or count Flows by it | `region=eu` |
| the state meta | it says something about one state of the Flow | who has to approve |

## A step can run twice

A worker charges a card and loses power before it can say so. The order is due again, and the next worker charges the card a second time. No queue can prevent this, because the card and the order are in two systems. So make the step safe to repeat:

- Give the other system an idempotency key made of the Flow's id and the step, such as `order-1001-charge`. Nearly every payment provider takes one, and then it charges once.
- Where the other system takes no key, write down what you are about to do. A [reserved effect](governance.md#effects-do-something-once) tells the next worker that somebody got this far.

What the server does promise is that a Flow *moves* once: one transition, one result, however many workers tried.

## Codec

How your objects become the bytes the server stores. `JsonCodec` turns maps, lists and records into JSON and is right for most programs. `RawCodec`, the default of `connect(url)`, takes bytes as they are. Every program that works on the same Flows needs the same codec. More in [Configuration](configuration.md#codecs).

## Two servers

| | [FerricStore](https://github.com/ferricstore/ferricstore) | ferricstore2 |
| --- | --- | --- |
| Flows: queues, workflows, schedules, governance | yes | yes |
| key-value, lists, streams, Pub/Sub, transactions, locks | yes | no |
| handing a claimed Flow back (`release`, `drain`) | not in 0.12 | 0.2.11 or newer |
| preferring partitions | not in 0.12 | 0.2.12 or newer |
| runs [next to your program](embedded-node.md) as a child process | no | yes |

A program that uses only Flows runs on either one. To move, it changes the address.
