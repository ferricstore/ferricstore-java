# Key-value stores

Caches, sessions, counters, locks, high-score lists, logs of events: data beside your Flows, on the same server and through the same client.

**This needs the FerricStore (Elixir) server; ferricstore2 has only Flows** and answers these commands with an error.

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.SetOptions;
import com.ferricstore.ZAddMember;
import java.util.List;
import java.util.Map;

public class ShopPage {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            // Protect the page: 20 requests a minute for each visitor.
            if (!client.ratelimitAdd("page:visitor-7", 60_000, 20, 1).allowed()) {
                System.out.println("too many requests, please wait");
                return;
            }

            // Keep a slow answer for ten minutes.
            Object prices = client.kv().get("prices:pens");
            if (prices == null) {
                prices = Map.of("blue", 120, "red", 140); // read them from the database here
                client.kv().set("prices:pens", prices, SetOptions.builder().exSeconds(600).build());
            }
            System.out.println(prices);

            // Count the visit, and remember which products are looked at most.
            System.out.println("visit number " + client.kv().incr("visits:pens"));
            client.zset().zadd("popular", List.of(new ZAddMember(1, "pen-blue")));
            client.zset().zincrBy("popular", 1, "pen-blue");
        }
    }
}
```

## Which store for what

| You have | Use | Such as |
| --- | --- | --- |
| one value under a name | `client.kv()` | a cached page, a session, a counter |
| an object whose fields change one by one | `client.hash()` | a customer's profile, a shopping cart |
| things in order, added and taken at the ends | `client.lists()` | the last ten pages someone saw |
| a set without doubles | `client.sets()` | the tags of an article |
| things ordered by a number | `client.zset()` | a high-score list |
| a log that several programs read at their own speed | `client.stream()` | order events for mail and for statistics |
| a JSON document, read and written as a whole | `client.json()` | a configuration |
| places | `client.geo()` | the shops near an address |

And for large amounts, where an answer that is nearly right is enough and memory matters:

| The question | Use |
| --- | --- |
| Was customer 1234 here today? | `client.bitmap()` |
| How many different visitors? | `client.hyperloglog()` |
| Did I see this before? | `client.bloom()`, or `client.cuckoo()` when members must be removed again |
| How often did this happen? | `client.cms()` |
| What happens most often? | `client.topk()` |
| How long do 95 of 100 requests take? | `client.tdigest()` |

Each class explains its methods with examples. For a command without a method there is `client.command("NAME", ...)`.

**For work that somebody has to do, use a Flow and not a list.** A worker that takes a job from a list and crashes has lost it; a [queue](queue-workers.md) gives it to the next worker.

## Values

What you store goes through the [codec](configuration.md#codecs) of the client, and comes back as it was. Keys, and the names of the fields in a hash, are plain text.

A value stays until you delete it. Give it a time to live when you store it, or later:

```java
client.kv().setex("session:ada", 1_800, Map.of("customer", "customer-7"));
client.kv().expire("session:ada", 1_800); // another half hour, at each request
Object session = client.kv().get("session:ada"); // null when it has expired
```

Store something only if nobody was faster, or only if it is still what you read:

```java
boolean mine = client.kv().setnx("username:ada", "customer-7");
boolean closed = client.cas("order:1001:status", "open", "closed", null);
```

## Locks

A lock lets one program at a time do something, across all your machines. It ends by itself, so a crash does not leave it closed.

```java
String me = "importer-" + UUID.randomUUID();
try {
    client.lock("import:prices", me, 60_000);
    try {
        System.out.println("importing the prices"); // call extendLock when this takes longer
    } finally {
        client.unlock("import:prices", me);
    }
} catch (LockHeldException someoneElse) {
    System.out.println("the import is running already");
}
```

`LockNotOwnedException` from `extendLock` or `unlock` means that your time was up and somebody else may have the lock: stop the work.

When work *must* be finished by somebody after a crash, a Flow is the better tool.

## Compute a slow value once

When a popular entry of a cache expires, a hundred requests would all ask the database at the same time. `fetchOrCompute` lets one of them do it, and the others wait for its answer:

```java
FetchOrComputeResult report = client.fetchOrCompute("report:april", 30_000, null);
Object value = report.value();
if (report.shouldCompute()) {
    try {
        value = Map.of("orders", 42); // the slow part
        client.fetchOrComputeResult("report:april", report.ownershipToken(), value, 3_600_000);
    } catch (IllegalStateException failed) {
        client.fetchOrComputeError("report:april", report.ownershipToken(), failed.getMessage());
        throw failed;
    }
}
```

## Several changes together

Commands of a transaction take effect together, with nothing of anyone else between them. Give the keys a common part in braces: only then are they kept in one place, which a transaction needs.

```java
client.kv().set("{pen}:stock", 3);
try (FerricStoreTransaction sale = client.transaction(List.of("{pen}:stock"))) {
    long stock = Long.parseLong(String.valueOf(client.kv().get("{pen}:stock")));
    if (stock > 0) {
        sale.command("DECR", "{pen}:stock").command("INCR", "{pen}:sold");
        boolean sold = !sale.execute().isEmpty(); // empty: somebody changed the stock meanwhile
        System.out.println(sold ? "sold" : "try again");
    }
}
```

## Tell other programs

A **stream** keeps its events, and every group of readers gets each of them once, also when it was down for a while:

```java
client.stream().xadd("orders", "*", Map.of("order_id", "order-1001", "event", "paid"));
```

**Pub/Sub** reaches only those who listen at this moment. It is right for "the prices changed, throw away your copy":

```java
try (FerricStorePubSub session = client.pubsubSession()) {
    session.subscribe("prices:changed");
    client.publish("prices:changed", "pen");
    PubSubMessage changed = session.getMessage(Duration.ofSeconds(1)); // null when nothing came
    System.out.println(changed);
}
```

## Over HTTP

Everything here works over HTTP too, but for what needs a connection of its own: transactions, listening with Pub/Sub, and `fetchOrCompute`. The client refuses those before it sends anything. See [Configuration](configuration.md#http).
