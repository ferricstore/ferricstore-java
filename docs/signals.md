# Signals: wait for something outside

An order waits for its payment, a sign-up waits until the mail is confirmed, a draft waits until somebody reads it. Move the Flow to a state that no worker claims, and send it a **signal** when the thing has happened. Nothing runs and nothing asks again and again in the meantime.

```java
import com.ferricstore.CreateOptions;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.FlowWrongStateException;
import com.ferricstore.JsonCodec;
import com.ferricstore.Outcomes;
import com.ferricstore.SignalOptions;
import com.ferricstore.Workflow;
import com.ferricstore.WorkflowClient;
import java.util.Map;

public class Payments {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            client.create(CreateOptions.builder("order-3001", "webshop-order")
                    .state("waiting-for-payment") // no worker claims this state
                    .payload(Map.of("item", "lamp"))
                    .idempotent(true)
                    .build());

            onPaymentWebhook(client, "evt_81", "order-3001", "R-556");
            onPaymentWebhook(client, "evt_81", "order-3001", "R-556"); // providers call twice

            Workflow order = new WorkflowClient(client).workflow("webshop-order", "waiting-for-payment");
            order.state("paid", ctx -> {
                System.out.println("pack it, receipt " + ctx.value("receipt"));
                return Outcomes.complete("shipped");
            });
            System.out.println(order.worker("packer-1", null).runOnce() + " order packed");
        }
    }

    private static void onPaymentWebhook(
            FerricStoreClient client, String eventId, String orderId, String receipt) {
        try {
            client.signal(orderId, SignalOptions.builder("paid")
                    .ifState("waiting-for-payment")
                    .transitionTo("paid")
                    .value("receipt", receipt)
                    .idempotencyKey(eventId)
                    .build());
        } catch (FlowWrongStateException movedOn) {
            System.out.println(orderId + " does not wait for a payment any more");
        }
    }
}
```

## What a signal can do

- **It is written down** in the Flow's [history](history.md), with its name and time.
- **It can move the Flow**, with `transitionTo`. That needs `ifState`: the signal then counts only in that state, or in one of several. In any other state it throws a `FlowWrongStateException` and changes nothing.
- **It can leave [named values](payloads-and-values.md#named-values)** for the next step, such as the receipt or the answer of a person.
- **It can come once.** Give the event's own id as `idempotencyKey`, and the same signal a second time changes nothing. ferricstore2 answers it with `OK`. FerricStore looks at `ifState` first, so there it throws a `FlowWrongStateException` when the first one moved the Flow on. The same key with other content is refused.

The sender needs no lease and need not know which worker had the Flow. It does need the Flow's id and its partition, so put them in what you give to the other system, such as the metadata of the payment.

## A signal that only leaves a note

Without `transitionTo` the Flow stays where it is:

```java
client.signal("ticket-9", SignalOptions.builder("customer-wrote")
        .partitionKey("customer-7")
        .value("last-mail", "any news?")
        .overrideValue("last-mail") // there may be one from before
        .build());
```

## Wait, but not for ever

A Flow that waits for a payment should give up some day. Create it with a time, and let a worker claim the waiting state: until that time nobody gets it, and the signal moves it away before.

```java
client.create(CreateOptions.builder("order-3002", "webshop-order")
        .state("waiting-for-payment")
        .payload(Map.of("item", "chair"))
        .runAtMs(System.currentTimeMillis() + Duration.ofDays(3).toMillis())
        .build());

Workflow order = new WorkflowClient(client).workflow("webshop-order", "waiting-for-payment");
order.state("waiting-for-payment", ctx -> Outcomes.fail("not paid within three days"));
order.state("paid", ctx -> Outcomes.complete("shipped"));
```

In a handler, `new TransitionOutcome(state, payload, runAtMs, priority)` does the same for a later step.

## A signal, or something else?

- To wait for a **time**, use `runAtMs`, or a [schedule](schedules.md) for something that repeats.
- To wait for **other Flows**, use [children](children.md).
- To ask a **person** and keep who decided what, use an [approval](governance.md#approvals-ask-a-person) together with a signal.
