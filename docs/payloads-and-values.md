# Payloads, named values and large values

Where the data of a Flow is kept, how steps pass data on to each other, and what happens with large data.

```java
import com.ferricstore.CreateOptions;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.Outcomes;
import com.ferricstore.TransitionOutcome;
import com.ferricstore.Workflow;
import com.ferricstore.WorkflowClient;
import com.ferricstore.WorkflowWorker;
import java.util.Map;

public class Contracts {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            Workflow contract = new WorkflowClient(client).workflow("sign-contract", "drafted");
            contract.state("drafted", ctx -> {
                String text = "Contract for " + ((Map<?, ?>) ctx.payload()).get("customer");
                ctx.client().valuePut( // for a later step, or for a page that shows it
                        text, "contract-text", ctx.id(), ctx.partitionKey(), null, true);
                return new TransitionOutcome("signed", null, null, null);
            });
            contract.state("signed", ctx -> {
                System.out.println("filing: " + ctx.value("contract-text"));
                return Outcomes.complete(Map.of("filed", true));
            });

            client.create(CreateOptions.builder("contract-31", "sign-contract")
                    .state("drafted")
                    .payload(Map.of("customer", "Ann"))
                    .idempotent(true)
                    .build());
            WorkflowWorker worker = contract.worker("clerk-1", null);
            while (worker.runOnce() > 0) {
                System.out.println("one round done");
            }
        }
    }
}
```

## The payload

The input of the work, one object. Your codec makes bytes of it: with `JsonCodec` a map, a list, a record or a text all work. A handler gets it back with `payload()`, or as your own type with `payloadAs(MyType.class)`.

A transition keeps the payload unless it brings a new one, so what the first step gets, the last one gets too.

When a Flow ends it has a result or an error as well. `client.get` does not bring these three: it says where they are, and `valueMGet` reads them.

```java
FlowRecord order = client.get("order-1001", "customer-7");
if (order != null && order.raw().get("result_ref") instanceof byte[] reference) {
    Object result = client.valueMGet(
            List.of(new String(reference, StandardCharsets.UTF_8))).get(0);
    System.out.println(result);
}
```

`payloadRef()` is the payload's reference; `result_ref` and `error_ref` are in `raw()`.

## Named values

A named value belongs to one Flow and has a name of its own: `receipt`, `contract-text`, `label`. One step leaves it, and a later one takes it, without packing everything into the payload. Every way to write a Flow can leave some:

```java
client.create(CreateOptions.builder("order-1002", "ship-order")
        .payload(Map.of("item", "lamp"))
        .value("address", "12 Elm Street") // with the new Flow
        .build());
client.signal("order-1002", SignalOptions.builder("customer-wrote")
        .value("last-mail", "please ring twice") // with a signal
        .build());
```

In a workflow handler `ctx.value("address")` reads one. A claim brings values only when you ask for them, with `ClaimDueOptions.builder(...).value("address")`.

**A name keeps its value.** Setting it to something else is refused unless you say so, with `overrideValue(name)` in the options, or with `override` in `valuePut`. So two workers cannot overwrite each other without noticing.

A `retry` cannot change named values: the client throws an `UnsupportedOperationException` before it sends anything.

## One value for many Flows

A long text that a thousand Flows need is stored once, and the Flows point at it. The value and the Flows must have the same partition key; any other Flow is refused with "CROSSSLOT":

```java
Map<String, Object> terms = client.valuePut("the terms of the spring sale",
        null, null, "spring-sale", Duration.ofDays(30).toMillis());
String reference = new String((byte[]) terms.get("ref"), StandardCharsets.UTF_8);
for (String customer : List.of("ann", "bob")) {
    client.create(CreateOptions.builder("sale-mail-" + customer, "send-email")
            .partitionKey("spring-sale")
            .payload(customer + "@example.com")
            .valueRef("terms", reference)
            .build());
}
```

Without a name and an owner the value stands for itself, and it is kept as long as you say.

A workflow handler reads it with `ctx.value("terms")`. After `claimDue` read it with `client.valueMGet(List.of(reference))`: ferricstore2 does not put shared values into the answer of a claim.

## Large values

A Flow with a large payload looks like any other to a worker: `QueueWorker`, `WorkflowWorker` and `claimDue` bring payloads of any size. Behind that, the server sends up to 64 KiB together with the Flow and keeps larger ones on disk, and the client fetches those with a second request for the whole batch.

- When you set `payloadMaxBytes` on a claim, larger payloads stay away. `payloadOmitted()` is then `true`, and `payloadSize()` says how large it is.
- `valueMGet(references, maxBytes)` leaves large values out as well and gives you a map with `value_size` in their place.
- Over HTTP a request can hold 1 MiB unless you raise [the limit](configuration.md#http) on both sides.

Above a few megabytes, keep the data in object storage and put its address in the payload. The [large payloads example](../ferricstore-examples/src/main/java/com/ferricstore/examples/LargePayloadsExample.java) is a complete program.

## Attributes and state meta

**Attributes** are short facts to find and count Flows by, such as the region or the plan of a customer:

```java
client.create(CreateOptions.builder("ticket-9", "ticket")
        .partitionKey("customer-7")
        .attribute("region", "eu")
        .attribute("plan", "pro")
        .build());
```

[Queries](queries.md) can filter by any of them. To [list and count](queries.md#counts-for-a-dashboard) the values an attribute has, name it in the type's policy.

**State meta** says something about one state, such as who has to approve while the Flow is in `review`. The server keeps it for each state by itself, so moving on does not mix it with what the next state says. A query finds it as `state_meta.review.approver`.
