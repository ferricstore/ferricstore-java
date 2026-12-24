# Schedules: at a time, or again and again

A report on weekdays at nine, a look into a mailbox every minute, one reminder next Tuesday. A schedule makes a Flow each time it is due, and your workers take it like any other. The server keeps the schedule, so it goes on after a restart, and there is no cron on some machine that nobody remembers.

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.FlowSchedules;
import com.ferricstore.JsonCodec;
import com.ferricstore.QueueClient;
import java.time.Instant;
import java.util.Map;

public class Reports {
    public static void main(String[] args) {
        JsonCodec json = new JsonCodec();
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", json)) {
            FlowSchedules schedules = client.flowSchedules();
            Map<String, Object> made = schedules.create("sales-report",
                    FlowSchedules.CreateOptions.builder(Map.of(
                                    "type", "make-report",
                                    "payload", json.encode(Map.of("report", "sales"))))
                            .cron("0 9 * * MON-FRI")
                            .timezone("Europe/Rome")
                            .overwrite(true)
                            .build());
            System.out.println("next: " + Instant.ofEpochMilli((Long) made.get("next_run_at_ms")));

            schedules.fire("sales-report", null, null); // now, to try it
            new QueueClient(client).queue("make-report").worker("reports-1").runOnce(report -> {
                System.out.println("making " + report.payload());
                return "done";
            });
        }
    }
}
```

**Encode the payload yourself**, as above. A schedule stores it as you give it, not with the client's codec, and a worker with a `JsonCodec` could not read it otherwise. The same goes for `values`.

## Say when

Set one of these:

| Method | When |
| --- | --- |
| `cron("0 9 * * MON-FRI")` | minute, hour, day of month, month, day of week. `timezone("Europe/Rome")` says whose nine o'clock, and follows summer time; without it the hours are UTC |
| `everyMs(60_000)` | again and again, with this many milliseconds between, from now or from `startAtMs` |
| `delayMs(3_600_000)` | once, this long from now |
| `atMs(time)` | once, at this time |

`maxFires` and `endAtMs` end a schedule by themselves.

For one piece of work at a later time you need no schedule: `CreateOptions.builder(...).runAtMs(time)` does it.

## Say what to make

The map describes the Flow. `type` is required. `state`, `partition_key`, `priority`, `payload`, `values`, `value_refs` and `correlation_id` are as for any new Flow. The ids are made for you, `<id_prefix>:<time>:<count>`, and the prefix is the schedule's name unless you give one.

Payload and values together can be 8 KiB. For more, store the value once with [`valuePut`](payloads-and-values.md#one-value-for-many-flows) and give its reference as `payload_ref`.

## When the last one is still running

`overlapPolicy` says what to do when a new Flow is due and the one before has not ended:

| | |
| --- | --- |
| `allow` | make it all the same. This is the default |
| `skip` | leave this time out |
| `queue_after_previous` | make it as soon as the last one has ended |
| `fail_schedule` | stop the schedule in the state `failed`, for a person to look at |

```java
client.flowSchedules().create("mailbox", FlowSchedules.CreateOptions.builder(
                Map.of("type", "check-mail"))
        .everyMs(60_000)
        .overlapPolicy("skip")
        .overwrite(true)
        .build());
```

## Set it when your program starts

`overwrite(true)` replaces a schedule of the same name, so every deploy can set all of them. Without it, a name that is taken throws a `FlowAlreadyExistsException`.

## Look after them

```java
FlowSchedules schedules = client.flowSchedules();
schedules.pause("mailbox", null);  // while the mail server is down
schedules.resume("mailbox", null); // goes on with the next time it is due
for (Map<String, Object> schedule : schedules.list(null)) {
    System.out.println(new String((byte[]) schedule.get("id"), StandardCharsets.UTF_8)
            + " made " + schedule.get("fire_count") + " Flows");
}
schedules.delete("mailbox", null); // the Flows it made stay
```

Texts in the answers are `byte[]`, numbers and times are `Long`.

`fire(name, null, null)` makes the Flow at once, for a "run now" button. A schedule that is paused or does not exist throws a `NativeServerException`.
