# Children: split work up and join it again

One Flow can start others and wait until they are done: an order with a parcel for each warehouse, a photo in three sizes, a question to three models. The server counts the children and moves the parent on when the last one ends. No worker is busy while the parent waits.

```java
import com.ferricstore.ChildResult;
import com.ferricstore.ChildSpec;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.Outcomes;
import com.ferricstore.QueueClient;
import com.ferricstore.WaitForChildrenOutcome;
import com.ferricstore.Workflow;
import com.ferricstore.WorkflowClient;
import java.util.List;
import java.util.Map;

public class PhotoSizes {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            Workflow photo = new WorkflowClient(client).workflow("prepare-photo", "received");
            photo.state("received", ctx -> WaitForChildrenOutcome.builder(
                            List.of(
                                    new ChildSpec(ctx.id() + "-small", "resize", Map.of("width", 200)),
                                    new ChildSpec(ctx.id() + "-large", "resize", Map.of("width", 2000))),
                            "waiting-for-sizes", "resized", "resize-failed")
                    .groupId("sizes")
                    .build());
            photo.state("resized", ctx -> Outcomes.complete(ctx.childResults("sizes").children().stream()
                    .map(ChildResult::result)
                    .toList()));
            photo.state("resize-failed", ctx -> Outcomes.fail("a size could not be made"));

            photo.start("photo-77", Map.of("file", "beach.jpg"));
            photo.worker("photos-1", null).runOnce(); // starts the children

            new QueueClient(client).queue("resize").worker("resizer-1").partitionKey("ANY").runOnce(size ->
                    Map.of("file", size.id() + ".jpg", "width", size.payloadAs(Map.class).get("width")));

            photo.worker("photos-1", null).runOnce(); // collects the results
            System.out.println(client.get("photo-77", null).state());
        }
    }
}
```

## Start them from a handler

Return `Outcomes.waitForChildren(children, waitState, success, failure)`, or build a `WaitForChildrenOutcome` when you need more than that:

| Setting | What it says | Unless you set it |
| --- | --- | --- |
| `children` | one `ChildSpec` for each: id, type, payload, and if you like a partition, named values and a time limit. A child starts in the state `queued` | |
| `waitState` | the state the parent waits in; no worker should claim it | |
| `success` | where the parent goes when the wait is over | |
| `failure` | where it goes when a child failed and that counts | |
| `groupId` | a name, for a parent that has several groups | `default` |
| `waitMode` | `all`: until every child has ended; `any`: until one has completed | `all` |
| `onChildFailed` | `fail_parent`: one failed child sends the parent to `failure` at once; `ignore`: a failed child counts as one that has ended | `fail_parent` |
| `onParentClosed` | `cancel_children` or `abandon_children`, when the parent ends first | `cancel_children` |

Register a handler for `success` and one for `failure`.

Return the outcome, and do not call `client.spawnChildren` from a handler and then transition: a fast child could end before the parent waits. Starting the children and moving the parent is one step on the server: all of it happens or nothing.

Outside a handler, `client.spawnChildren(SpawnChildrenOptions)` does the same for a Flow you hold, or for one that nobody holds.

## Read their results

`ctx.childResults(groupId)` in a handler, or `client.childResults(parentId, partitionKey, groupId)` anywhere, gives every child with its `status`, `result` and `error`, ordered by id. You can call it while they still run, for a progress bar:

```java
ChildGroupResults sizes = client.childResults("photo-77", null, "sizes");
if (sizes != null) {
    long done = sizes.children().stream().filter(size -> size.status().equals("completed")).count();
    System.out.println(done + " of " + sizes.children().size() + " sizes are ready");
}
```

## Take the first answer

With `waitMode("any")` the parent goes on when one child has completed. The others run on until the parent ends, and are then cancelled. Add `onChildFailed("ignore")`, or the first failure ends the race.

```java
WorkflowHandler ask = page -> WaitForChildrenOutcome.builder(
                List.of(
                        new ChildSpec(page.id() + "-a", "translate", page.payload()),
                        new ChildSpec(page.id() + "-b", "translate", page.payload())),
                "translating", "translated", "untranslated")
        .waitMode("any")
        .onChildFailed("ignore")
        .build();
```

## Good to know

- **Children without a partition of their own are in the parent's.** A worker for them has to name that partition or say `partitionKey("ANY")`, also when you made the parent without a partition.
- Children in another partition than the parent are usually refused with `CROSSSLOT`, because the server keeps the family in one place.
- When one child names a partition, all of them must.
- Each child knows its parent. `client.byParent` lists the children of a Flow, and `client.byRoot` a whole family.
- A parent and a child cannot be [rewound](history.md#going-back-to-an-earlier-state).
- It needs ferricstore2, or FerricStore 0.11.19 or newer. [FanoutExample](../ferricstore-examples/src/main/java/com/ferricstore/examples/FanoutExample.java) is another complete program.
