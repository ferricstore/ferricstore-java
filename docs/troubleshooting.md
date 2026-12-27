# Troubleshooting

By what you see. When you want to know what happened to one Flow, begin with its record and its history:

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.FlowRecord;
import com.ferricstore.JsonCodec;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public class LookAtAFlow {
    public static void main(String[] args) {
        String id = args.length > 0 ? args[0] : "welcome-ann";
        String partition = args.length > 1 ? args[1] : null;
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            FlowRecord flow = client.get(id, partition);
            if (flow == null) {
                System.out.println("no Flow " + id + " in the partition " + partition);
                return;
            }
            System.out.println(flow.type() + " in state " + flow.state()
                    + ", " + flow.raw().get("attempts") + " failed tries");
            for (Object entry : client.history(id, partition, 50)) {
                Map<?, ?> fields = (Map<?, ?>) ((List<?>) entry).get(1);
                fields.forEach((name, value) -> System.out.print(name + "="
                        + (value instanceof byte[] text ? new String(text, StandardCharsets.UTF_8) : value)
                        + " "));
                System.out.println();
            }
        }
    }
}
```

## A worker gets nothing

`claimed()` stays 0 although there is work. In the order of how often it happens:

1. **The Flow has a partition key.** A claim without one sees only Flows that were made without one. Add `.partitionKey("ANY")`, or the key.
2. **Another state.** A queue worker takes `queued`; a workflow worker the states you named. `client.get(...).state()` shows where the Flow is.
3. **Another type.** The name must be the same to the letter.
4. **It is not due.** It has a start time, or it waits after a failed try.
5. **Somebody holds it.** The state is `running`. It comes back when the lease ends.
6. **A `fifo` state.** The Flow before it in the same partition has not left the state yet.
7. **An empty preference.** `preferPartitions` only orders the work. It does not widen what the worker may take.

## `client.get` returns `null`

The Flow was made with a partition key and you did not give it. Or it has ended, and its retention is over (7 days unless you changed it).

## The payload is `null`

`get`, `list` and the other reads bring the Flow without its payload, result and error. Read them by their reference:

```java
FlowRecord order = client.get("order-1001", "customer-7");
if (order != null && order.payloadRef() != null) {
    System.out.println(client.valueMGet(List.of(order.payloadRef())).get(0));
}
```

`claimJobs` and push subscriptions bring none either; `claimDue` and the workers do.

## The payload is text like `{id=7}`, or a `byte[]`

The program that stored it, or the one that reads it, uses `RawCodec`: the default of `connect(url)`, and of the Spring starter. Use `JsonCodec` in both. A text like `{id=7}` is a map that a version before 0.10 stored with `RawCodec`, and cannot be read back.

## `failed to decode JSON payload`

Another program stored the Flow with another codec: the text is not JSON. All programs that share Flows need the same codec.

## `StaleLeaseException`

You do not hold the Flow any more. Another worker may have it now, so drop the result. A worker [renews its leases](queue-workers.md#work-that-takes-longer-than-the-lease), so the usual reasons are:

- The process stood still, or had no connection, for longer than the lease. Take a longer `leaseMs`.
- The handler took longer than the lease, and you turned the renewal off or do the claiming yourself. Call `extendLease` in between.
- If your code does the claiming, use the tokens of the newest claim. `step` and `advance` give you new ones each time.

## `FlowAlreadyExistsException`

The id is taken. If it is the same work, that is what ids are for: use `idempotent(true)`, or catch it. If it is other work, choose an id that says so.

`flow idempotency conflict` means that you did say `idempotent(true)`, but the Flow under this id has another payload. Is it the same map? The bytes count, so [sort the keys](configuration.md#json-that-stays-the-same) when you gave `JsonCodec` a mapper of your own.

## `CROSSSLOT Flow shared value refs must hash to the Flow shard`

The value that `valueRef` points at is in another partition than the Flow. Give `valuePut` and the Flow [the same partition key](payloads-and-values.md#one-value-for-many-flows).

## `FerricStore requires authentication`, `unauthenticated`

The server has users, and this program does not say who it is. Put user and password into [the address](configuration.md), and for HTTP into the options. A server asks everybody to sign in from the moment it has a second user or a password for `default`, and over HTTP [always](configuration.md#http).

## `flow value ... already exists with different digest`

The Flow has another value under this name, and the whole command was refused, so a `complete` with such a value did not complete the Flow. If it may be replaced, say so with `overrideValue(name)`, or `override` in `valuePut`.

## `FlowWrongStateException`

The Flow is in another state than the one you named. A Flow you have claimed is in `running`, so that is what `TransitionOptions` wants as the first state, whatever the state was before you claimed it.

## The work is done twice

- The worker lost its lease, so another one starts while the first one still works. See above.
- The worker crashed between the work and its report. That cannot be prevented, so make a second run [harmless](production.md#a-second-run-must-do-no-harm).
- A signal arrived twice: give it an `idempotencyKey`.

## A Flow is tried over and over

- `Outcomes.release(reason)` without a time makes it ready at once, and the next round takes it again. Give a time.
- A Flow went on after a durable step and has no handler for the step's target state: `no workflow handler for state ...`. [The checker](check.md) finds such states.

## `native connection is closed`

The client was closed, for example at the end of its `try` block, and something still uses it. For a transaction or a Pub/Sub session it can also mean that its connection was lost: open a new one.

## `failed to reconnect native connection`

The connection was lost and the server cannot be reached. Each command tries again, so [catch the exception and wait a little](production.md#connect-again).

## The server cannot be reached

- Is something listening? `ferric://` uses port 6388, and HTTP has a port of its own.
- `NOAUTH Authentication required.`: put a user into the address, or into `HttpTransportOptions`.
- `WRONGPASS`: the name or the password is wrong. Characters such as `@` in a password must be percent-encoded in an address.
- `NOPERM`: this user may not run this command, or not on this partition or key.
- FerricStore in Docker answers nobody from outside while it has no password. Set one, or on your own machine start it with `FERRICSTORE_PROTECTED_MODE=false`.
- A certificate error with `ferrics://` or `https://`: the server's certificate comes from an authority that Java does not know. Give [your own `sslContext`](configuration.md#the-native-protocol).

## The server does not know a command

- `... is not supported by this server`: a [key-value](key-value.md) command on ferricstore2, which has only Flows.
- `native unsupported opcode`: the server is older than the command. `release` and `drain` need ferricstore2 0.2.11 or newer.
- `ClaimPreferenceUnsupportedException`: `preferPartitions` needs ferricstore2 0.2.12 or newer.
- `FlowPushUnsupportedException`: push subscriptions do not work over HTTP.

## `OverloadedException`

The server is too busy, or has too little memory or disk left. Nothing was done. Wait `retryAfterMs()` and send it again. If it goes on, there is more work than the server or your workers can take: start more workers, or slow down the program that creates the Flows. Near the end of its memory or disk the server refuses only new work, so running workers go on. An embedded node on a laptop whose disk is nearly full does this too: make room, or start it with `--min-free-disk 0`.

## `maxPendingRequests` reached

Your program sends commands faster than they are answered. Wait for some of the futures before you send more, use the `...Many` methods, or raise the [limit](configuration.md#the-native-protocol).

## A query is refused

The message says what is wrong, where, and what to write instead. See [the common mistakes](queries.md#common-mistakes).

## A number I printed looks like `[B@1b6d3586`

That is a `byte[]`. Texts in raw answers, such as those of `history`, `flowQuery` and `flowGovernance`, are not decoded: `new String((byte[]) value, StandardCharsets.UTF_8)`.
