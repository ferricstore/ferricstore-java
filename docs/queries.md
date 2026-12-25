# Queries: find and count Flows

Which orders of this customer failed? How many wait? For support pages, dashboards and repair scripts. For one Flow whose id you know, use `client.get`.

```java
import com.ferricstore.CreateOptions;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public class OrderSearch {
    public static void main(String[] args) throws InterruptedException {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            for (int number = 1; number <= 3; number++) {
                client.create(CreateOptions.builder("search-order-" + number, "shop-order")
                        .state("paid")
                        .partitionKey("customer-12")
                        .attribute("region", "eu")
                        .idempotent(true)
                        .build());
            }

            Thread.sleep(1_500); // FerricStore finds new Flows a second later, ferricstore2 at once
            Map<String, Object> page = client.flowQuery(
                    "FROM runs WHERE partition_key = @customer AND type = 'shop-order' "
                            + "AND attribute.region = @region "
                            + "ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS (run_id, state)",
                    Map.of("customer", "customer-12", "region", "eu"));
            for (Object row : (List<?>) page.get("records")) {
                Map<?, ?> order = (Map<?, ?>) row;
                System.out.println(text(order.get("id")) + " is " + text(order.get("state")));
            }
        }
    }

    private static String text(Object value) {
        return value instanceof byte[] bytes
                ? new String(bytes, StandardCharsets.UTF_8)
                : String.valueOf(value);
    }
}
```

**FerricStore finds a change up to a second later**, in every query, list and count. ferricstore2 finds it at once. `client.get` shows the newest state on both, so decide about one Flow with that.

## Ready-made ones

These need no query language and give you `FlowRecord`s. All of them look into one partition, so the partition key is required, and they return at most 100.

| Method | Finds |
| --- | --- |
| `client.list(type, state, partition, count)` | Flows in one state, the one that changed longest ago first |
| `client.terminals(type, state, partition, count)` | Flows that have ended |
| `client.failures(type, partition, count)` | Flows that failed for good |
| `client.stuck(type, partition, count, olderThanMs, nowMs)` | Flows whose lease has ended and which nobody took over |
| `client.byParent(id, partition, count)`, `client.byRoot(...)` | [children](children.md) of a Flow, and a whole family |
| `client.byCorrelation(id, partition, count)` | Flows that carry an id of yours, such as the web request that made them |

## The language

`flowQuery` takes one query in FQL1. It looks like SQL but starts with `FROM`, and there is no `SELECT`, `OR`, `NOT`, `<`, `>` or `!=`. There are four kinds:

| To read | Write |
| --- | --- |
| one Flow | `FROM runs WHERE partition_key = @p AND run_id = @id RETURN RECORD` |
| a page of Flows | `FROM runs WHERE partition_key = @p AND state = @s ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS` |
| how many Flows | `FROM runs WHERE partition_key = @p AND state = @s RETURN COUNT` |
| one Flow's events | `FROM events WHERE run_id = @id AND partition_key = @p ORDER BY event_id ASC LIMIT 50 RETURN RECORDS` |

Values go in as parameters: `@customer` in the query, `customer` in the map. So what a user typed can never change the query.

`RETURN RECORDS (run_id, state)` brings only these fields. `run_id` is called `id` in the answer. Texts come as `byte[]` over the native protocol, numbers as `Long`.

A count is in `result`:

```java
Map<String, Object> answer = client.flowQuery(
        "FROM runs WHERE partition_key = @customer AND state IN ('paid', 'packed') RETURN COUNT",
        Map.of("customer", "customer-12"));
System.out.println(((Map<?, ?>) answer.get("result")).get("value") + " orders are open");
```

## Page by page

A page holds at most 100 Flows. For the next one send the same query and parameters, with the cursor of the last answer:

```java
String orders = "FROM runs WHERE partition_key = @customer ORDER BY updated_at_ms DESC LIMIT 25 ";
Map<String, Object> page =
        client.flowQuery(orders + "RETURN RECORDS", Map.of("customer", "customer-12"));
while (true) {
    System.out.println(((List<?>) page.get("records")).size() + " orders on this page");
    Map<?, ?> next = (Map<?, ?>) page.get("page");
    if (!Boolean.TRUE.equals(next.get("has_more"))) {
        break;
    }
    page = client.flowQuery(
            orders + "CURSOR @cursor RETURN RECORDS",
            Map.of("customer", "customer-12", "cursor", next.get("cursor")));
}
```

A cursor lasts five minutes and may not outlive a restart of the server. Start again from the first page then.

## Common mistakes

| Mistake | Write instead |
| --- | --- |
| no `partition_key` in a page or a count | exactly one `partition_key = @p`; `IN` and `BETWEEN` do not count |
| reading a Flow that has a partition by `run_id` alone | add `partition_key = @p`: without it the answer is no record, not an error |
| `attr.region`, `attributes.region` | `attribute.region` or `attribute['region']` |
| `ORDER BY state`, `ORDER BY run_at_ms` | 1 or 2 of `created_at_ms`, `updated_at_ms`, `next_run_at_ms`, `lease_deadline_ms`, `priority`, `attempts`, `version`, `max_active_ms` |
| `ORDER BY updated_at_ms` | `ORDER BY updated_at_ms DESC`: `ASC` or `DESC` is required |
| `LIMIT @n`, `LIMIT 500` | a number from 1 to 100, written in the query |
| `CURSOR 'fqc1_...'` | `CURSOR @cursor`, only on the query that gave it |
| `updated_at_ms > @t` | `updated_at_ms BETWEEN @from AND @to` (both ends in) or `FROM @from TO @to` (end out) |
| `state = "failed"` | `state = 'failed'`, or a parameter |
| `priority = @n` with `"5"` | an `int` or a `long`: a number field takes no text |

## When a query is refused

A `FlowQueryException` is thrown. Its message has everything the server said:

```text
ERR FQL1 query shape is not supported [unsupported_query_shape] at line 1, column 77, byte 77 — LIMIT
at the reported position must be a literal integer, not a parameter or keyword. Hint: Write a literal
integer between 1 and 100 directly in the query (for example, LIMIT 25).
```

`code()`, `detail()`, `hint()`, `position()` (all counted from 1) and `context()` give the parts, for example the fields a query may use. `getCause()` is the server's answer as it came. The ready-made queries throw the same exception.

## Counts for a dashboard

`client.flowInfo(type)` says how many Flows of a queue wait, run and have ended. It leaves out Flows with a partition, and states of your own such as `paid`. `client.flowInsights()` counts any state, within a partition and by attribute, and lists the values an attribute has. For that, name the attribute in the type's policy:

```java
client.installPolicy("ticket", FlowPolicyOptions.builder().indexedAttribute("region").build());
Map<String, Object> open = client.flowInsights().stats("ticket", FlowInsights.StatsOptions.builder()
        .state("open")
        .partitionKey("customer-7")
        .attribute("region", "eu")
        .build());
System.out.println(open.get("count") + " open tickets in eu");
```
