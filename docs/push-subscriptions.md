# Push subscriptions

The server sends work to you the moment it is there, instead of being asked for it. Use it when every millisecond between creation and start counts, such as a chat answer or a live thumbnail. For everything else a [queue worker](queue-workers.md) is less code.

```java
import com.ferricstore.ClaimDueOptions;
import com.ferricstore.ClaimedItem;
import com.ferricstore.CompleteOptions;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.FlowPushSubscription;
import com.ferricstore.JsonCodec;
import com.ferricstore.PushSubscriptionOptions;
import com.ferricstore.Queue;
import com.ferricstore.QueueClient;
import java.time.Duration;
import java.util.List;
import java.util.Map;

public class LiveThumbnails {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            Queue thumbnails = new QueueClient(client).queue("thumbnail");
            thumbnails.enqueue("thumbnail-1", Map.of("file", "beach.jpg"));
            thumbnails.enqueue("thumbnail-2", Map.of("file", "forest.jpg"));

            ClaimDueOptions wanted = ClaimDueOptions.builder("thumbnail", "live-1").leaseMs(60_000).build();
            try (FlowPushSubscription work = client.openPushSubscription(
                    PushSubscriptionOptions.builder(wanted).initialCredits(8).build())) {
                int done = 0;
                while (done < 2) {
                    List<ClaimedItem> batch = work.nextBatch(Duration.ofSeconds(5));
                    if (batch == null) {
                        continue; // nothing came in five seconds
                    }
                    for (ClaimedItem photo : batch) {
                        System.out.println("making " + photo.id());
                        client.complete(CompleteOptions.builder(
                                        photo.id(), photo.leaseToken(), photo.fencingToken())
                                .partitionKey(photo.partitionKey())
                                .build());
                    }
                    work.grantCredits(batch.size()); // room for as many again
                    done += batch.size();
                }
            }
        }
    }
}
```

## Credits

A credit is room for one Flow. The server sends work only while you have credits left, so it cannot flood you. Start with `initialCredits` (16 unless you set it), and grant one more for each Flow you have finished. Without that the server stops sending.

What arrives is **claimed for you**, and its lease begins when it is sent. So do not ask for more than you can finish within the lease.

## What you get

A batch holds ids, partitions and tokens, not payloads. Take the payload from what the id tells you, or read it with `client.get(id, partition).payloadRef()` and `valueMGet`. End every Flow yourself with `complete`, `retry`, `fail` or `transition`.

## When the connection is lost

A subscription lives on one native connection (`ferric://` or `ferrics://`; over HTTP it throws a `FlowPushUnsupportedException`). When the connection is lost, `nextBatch` first hands out what had arrived and then throws. Open a new subscription with the same client, which connects again. Flows you held come back when their lease ends.

The options of the claim that make no sense here are refused: `blockMs`, several states, payloads and named values.

## Preferred states and worker pools

With `ferricstore2` 0.2.18 or newer, push subscriptions accept `preferStates` on `ClaimDueOptions`, dynamic make-before-break updates via `subscription.updatePreferences(...)`, and opt-in `workerPool` membership on `PushSubscriptionOptions`:

```java
ClaimDueOptions wanted = ClaimDueOptions.builder("page", "artist-1")
        .state(null)
        .partitionKey("ANY")
        .preferStates(List.of("draw"))
        .build();
WorkerPoolOptions pool = WorkerPoolOptions
        .builder("page", List.of("book-1", "book-2", "book-3", "book-4"))
        .ttlMs(30_000)
        .build();
try (FlowPushSubscription work = client.openPushSubscription(
        PushSubscriptionOptions.builder(wanted).initialCredits(8).workerPool(pool).build())) {
    List<ClaimedItem> batch = work.nextBatch(Duration.ofSeconds(2));
    System.out.println(batch == null ? "idle" : batch.size() + " pages");
}
```

When pool assignments or preferences change, the subscription opens the replacement stream with zero initial credits, routes all subsequent `grantCredits` calls to the new stream, and keeps the previous stream open until its remaining credits are consumed before unsubscribing it (if the server closes a draining stream early, any unused credits are automatically transferred to the active stream). Because preferences are advisory and draining avoids leaking leased Flows, until the previous subscription's remaining credits are consumed, up to that many Flows may still arrive under the previous preference.

## Automatic temporary-login renewal

When `openPushSubscription` runs on a client connected with a self-renewable [temporary login](production.md#temporary-logins), the subscription automatically renews the login in the background. Pass `onLoginExpiring` on `PushSubscriptionOptions.Builder` to be notified when the login reaches its maximum lifetime or is revoked; the subscription unsubscribes so no new Flows arrive while you finish the batch already in hand:

```java
ClaimDueOptions wanted = ClaimDueOptions.builder("thumbnail", "live-1").leaseMs(60_000).build();
PushSubscriptionOptions options = PushSubscriptionOptions.builder(wanted)
        .initialCredits(8)
        .onLoginExpiring(event -> System.out.println("draining push: " + event.reason()))
        .build();
```

## Waiting on the server instead

A claim with `blockMs` waits on the server until something is due, for at most the time you give. It is nearly as quick, brings payloads, and works over HTTP too:

```java
ClaimDueOptions next = ClaimDueOptions.builder("thumbnail", "live-1").limit(10).blockMs(5_000).build();
for (FlowRecord photo : client.claimDue(next)) {
    System.out.println("making " + photo.payload());
    client.complete(CompleteOptions.builder(photo.id(), photo.leaseToken(), photo.fencingToken())
            .partitionKey(photo.partitionKey())
            .build());
}
```
