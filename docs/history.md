# History, going back, and trying another way

Every change of a Flow is kept with its time and its worker. Look here first when a Flow did not do what you expected. And because the history is kept, a Flow can go back to an earlier point of it, or copies can start from there.

```java
import com.ferricstore.CreateOptions;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.HistoryOptions;
import com.ferricstore.JsonCodec;
import com.ferricstore.Outcomes;
import com.ferricstore.QueueClient;
import com.ferricstore.QueueWorker;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;

public class WhatHappened {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            client.create(CreateOptions.builder("invoice-8", "send-invoice")
                    .payload(Map.of("to", "ann@example.com"))
                    .idempotent(true)
                    .build());
            QueueWorker worker = new QueueClient(client).queue("send-invoice").worker("billing-1");
            worker.runOnce(invoice -> Outcomes.fail("the template has a mistake"));
            print(client.history("invoice-8", null, 50));

            // The template is corrected: run it again from its beginning.
            List<?> created = (List<?>) client.history("invoice-8", null, 50).get(0);
            client.rewind("invoice-8", text(created.get(0)), null, "failed",
                    null, "corrected the template", null, false);
            worker.runOnce(invoice -> "sent");
            print(client.history("invoice-8", HistoryOptions.builder().reverse(true).count(1).build()));
        }
    }

    private static void print(List<Object> events) {
        for (Object entry : events) {
            String id = text(((List<?>) entry).get(0));
            Map<?, ?> fields = (Map<?, ?>) ((List<?>) entry).get(1);
            System.out.println(Instant.ofEpochMilli(Long.parseLong(id.split("-")[0]))
                    + " " + text(fields.get("event")) + " -> " + text(fields.get("state")));
        }
    }

    private static String text(Object value) {
        return new String((byte[]) value, StandardCharsets.UTF_8);
    }
}
```

## Read it

`client.history(id, partitionKey, count)` brings the newest `count` events, the oldest of them first. Each entry is a list of the event's id, `<milliseconds>-<version>`, and a map of its fields. All of it is text as `byte[]`, numbers too. For a Flow that does not exist the list is empty.

`HistoryOptions` choose a part of it:

| Option | What it does |
| --- | --- |
| `event("retry")`, `worker("w1")` | only events of one kind, or by one worker |
| `fromMs`, `toMs`, `fromEvent`, `toEvent`, `fromVersion`, `toVersion` | a range, both ends included |
| `reverse(true)` | the newest first |
| `values(true)` | the payloads, results and errors too, each up to `payloadMaxBytes` |

For chosen fields, or page by page, use `FROM events` in a [query](queries.md#the-language).

A history holds up to 100,000 events unless the type's policy says otherwise, and goes when the Flow goes: 7 days after its end, or what `retentionTtlMs` says.

## Going back to an earlier state

A Flow that failed is not lost. When the bug is fixed, `rewind` puts it back to an event of its history, and it runs again from there with the state and the payload it had then. Give the state you expect it to be in, such as `failed`, so you do not rewind one that somebody else has rewound already. The reason you give is kept in the history; FerricStore before 0.11.19 leaves it out.

- A Flow that a worker holds cannot be rewound.
- A Flow that has a parent or [children](children.md) cannot either.
- To do the same for many, list them with `client.failures(type, partition, count)` and rewind each.

## Trying another way on a copy

A **fork** copies a Flow as it was at an event, as often as you like, and does not touch the original: the same question answered with two prompts, three times each.

```java
List<Object> events = client.history("question-7", null, 50);
if (!events.isEmpty()) {
    String asked = new String((byte[]) ((List<?>) events.get(0)).get(0), StandardCharsets.UTF_8);
    client.flowForks().fork("question-7", asked, "prompt-test", "friendly",
            FlowForks.ForkOptions.builder().count(3).build());

    ClaimDueOptions copies = ClaimDueOptions.builder("answer-question", "test-worker")
            .state(null)
            .fork("prompt-test", "friendly")
            .limit(3)
            .build();
    for (FlowRecord copy : client.claimDue(copies)) {
        client.complete(CompleteOptions.builder(copy.id(), copy.leaseToken(), copy.fencingToken())
                .partitionKey(copy.partitionKey())
                .result("a friendly answer to " + copy.payload())
                .build());
    }
}
```

`prompt-test` is the experiment, and `friendly` is one arm of it. Only a claim that names both gets the copies, so your ordinary workers never see them. `client.flowForks().get("prompt-test")` shows how each arm does, and `cancel` ends the copies that are still open.

It needs ferricstore2, or FerricStore 0.12.25 or newer.
