# Production

What a service needs before you rely on it: a worker that connects again, that stops without losing time, that may do a thing twice without harm, and that tells you when something is wrong.

## A whole worker service

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.FerricStoreException;
import com.ferricstore.FlowRecord;
import com.ferricstore.JsonCodec;
import com.ferricstore.QueueClient;
import com.ferricstore.QueueWorkerResult;
import com.ferricstore.QueueWorkerSession;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class MailService {
    private static final AtomicBoolean STOPPING = new AtomicBoolean();
    private static final AtomicReference<QueueWorkerSession> CURRENT = new AtomicReference<>();

    public static void main(String[] args) throws InterruptedException {
        String url = System.getenv().getOrDefault("FERRICSTORE_URL", "ferric://127.0.0.1:6388");
        String name = "mailer-" + ProcessHandle.current().pid();
        Runtime.getRuntime().addShutdownHook(new Thread(MailService::stop));

        try (FerricStoreClient client = FerricStoreClient.connect(url, new JsonCodec());
                QueueWorkerSession session = new QueueClient(client)
                        .queue("send-email")
                        .worker(name)
                        .concurrency(8)
                        .blockMs(5_000) // wait at the server when there is nothing to do
                        .openSession(MailService::send)) {
            CURRENT.set(session);
            while (!STOPPING.get()) {
                try {
                    QueueWorkerResult round = session.runOnce();
                    if (round.claimed() > 0) {
                        System.out.println(round);
                    }
                } catch (FerricStoreException problem) {
                    // The next round connects again when the connection was lost.
                    System.err.println("trying again soon: " + problem.getMessage());
                    Thread.sleep(2_000);
                }
            }
            session.drain(); // stay connected until stop() has handed everything back
        }
    }

    private static Object send(FlowRecord mail) {
        System.out.println("sending " + mail.payload() + " with the key " + mail.id());
        return "sent";
    }

    /** Called when the process is asked to stop, for example by a deploy. */
    private static void stop() {
        STOPPING.set(true);
        QueueWorkerSession session = CURRENT.get();
        if (session != null) {
            System.out.println(session.drain(Duration.ofSeconds(25), "deploy"));
        }
    }
}
```

A [workflow worker](workflows.md#the-worker) runs in the same frame, with `openSession()` in place of `openSession(handler)`.

## Connect again

- One client for the process, shared by all threads.
- When the connection is lost, the commands that were on their way throw a `NativeProtocolException`. The next command opens a new connection, so keep the client. While the server is away each command throws, and the first one after it is back works.
- Only the first `connect` has to succeed: it throws when the server is not there yet.
- What belongs to one connection ends with it, such as a push subscription. Open it again.
- After an error, wait before the next try, and longer when it fails again. `OverloadedException.retryAfterMs()` says how long the server wants you to wait.
- Whether a command may be sent again when no answer came, is in [a table of its own](retries-and-errors.md#no-answer-is-it-safe-to-send-again).

## Stop without losing time

`drain` claims nothing more, lets running handlers finish, and hands back what is left when the time is up. Another worker can take those Flows at once, and no try is counted.

- Give it less time than your platform gives the process. Kubernetes and Docker wait 30 and 10 seconds unless told otherwise, and then kill it.
- Handing back uses `ferricstore2` (`0.2.11` or newer).
- A handler that is interrupted should end quickly. What it returns is ignored.

## A second run must do no harm

A worker can do the work and lose power before it says so; the Flow then runs again. See [A step can run twice](concepts.md#a-step-can-run-twice). So:

- Give every other system an idempotency key made of the Flow's id, and of the state when there are several.
- Use [durable steps](workflows.md#do-a-thing-once-durable-steps) for what costs money.
- Build ids from what the work is about, so a request that comes twice makes one Flow.

## Choose the lease

The lease says how long a Flow waits when its worker crashes. While a handler runs, the worker renews it, so it says nothing about how long a handler may take.

- 30 seconds are the default. A shorter `leaseMs` brings the Flows of a crashed worker back sooner, and costs a few more requests.
- Take it long enough for a pause: a worker that stands still for longer than the lease, for example in a garbage collection, loses its Flows.
- Give calls to other systems a time limit. A handler that hangs keeps its Flow for as long as the process lives, unless you say `leaseRenewal(false)`.

## Choose how much at once

- `concurrency` is what the systems behind the handler can take, and not the number of processors.
- More processes are fine: no two of them get the same Flow. Give each its own worker name, so the history says who did what.
- A steady `claimed() == 0` means there is nothing to do, or the worker looks in the wrong place: see [Troubleshooting](troubleshooting.md#a-worker-gets-nothing).

## Watch it

| Look at | With | Worry when |
| --- | --- | --- |
| how many Flows wait | `client.flowInfo(type)` for a queue, `flowInsights().stats` for a partition or a state of your own | the number keeps growing: more workers, or a slow system behind them |
| Flows nobody took over | `client.stuck(type, partition, count, olderThanMs, null)` | there are any: is a worker running? |
| Flows that failed for good | `client.failures(type, partition, count)` | there are more than usual |
| what a round did | the `QueueWorkerResult` of `runOnce` | `retried` goes up |
| the server | `client.ping()` | it throws |

```java
Map<String, Object> mails = client.flowInfo("send-email");
System.out.println("mails waiting: " + mails.get("queued") + ", failed: " + mails.get("failed"));
```

`flowInfo` counts Flows without a partition. When a Flow did something odd, its [history](history.md) says when, and which worker.

Failed Flows are kept, 7 days unless a policy says otherwise. After you fixed the bug, [rewind](history.md#going-back-to-an-earlier-state) them.

## Keep it small

- Payloads up to 64 KiB travel with the Flow. Larger ones work, but each needs another request. Keep files in object storage and put their address in the payload.
- Ended Flows need disk until their retention ends. For types with many short Flows [set it](retries-and-errors.md#a-policy-for-the-whole-type) to hours.

## Keep others out

A new server has one user, `default`, with no password, who may do everything.

Use `ferrics://` or `https://` as soon as the server is on another machine. Then do two things, in this order.

**1. Give `default` a password**, before others can reach the server:

```java
client.command("ACL", "SETUSER", "default", ">a-long-secret");
```

The server ends the connection at once, because its user changed. So the client may throw a `NativeProtocolException` here although the password is set. From now on nobody gets in without signing in.

**2. Make a user for each program**, which may do only its work. For one that sends the mails of one tenant:

```java
try (FerricStoreClient admin = FerricStoreClient.connect(
        "ferrics://default:a-long-secret@flows.example.com:6388")) {
    admin.command("ACL", "SETUSER", "mailer", "on", ">another-long-secret", "~tenant-a*",
            "+FLOW.CLAIM_DUE", "+FLOW.COMPLETE", "+FLOW.RETRY", "+FLOW.EXTEND_LEASE");
}
```

The mailer connects to `ferrics://mailer:another-long-secret@flows.example.com:6388`, with the password from its environment. The rules after `~` are patterns for partitions.

The other way round you can lock yourself out: the server asks everybody to sign in as soon as there is a second user, and FerricStore lets nobody sign in as a `default` without a password.

- Put no secrets into payloads, errors and attributes: everybody who may read the Flow sees them.

## Temporary logins

With `ferricstore2` 0.2.17 or newer, an autoscaler or control plane with `+acl|issue` can mint short-lived, partition- and type-scoped worker credentials instead of sharing static passwords:

```java
TemporaryLogin login = client.issueTemporaryLogin(
        IssueTemporaryLoginOptions.builder(300)
                .maxSeconds(3_600)
                .name("mailer")
                .types("send-email", "send-sms")
                .rules("~acme:*", "+@worker")
                .build());
System.out.println("issued " + login); // password is always printed as [REDACTED]

List<IssuedTemporaryLogin> active = client.listTemporaryLogins();
TemporaryLoginRenewal renewed = client.renewTemporaryLogin(login.username(), 600);
long revoked = client.revokeTemporaryLogins(
        RevokeTemporaryLoginsOptions.usernames(login.username()));
```

- `TemporaryLogin.password()` exposes the raw secret to hand to the worker, while `TemporaryLogin.toString()` always redacts it as `[REDACTED]`.
- `listTemporaryLogins()` lists the caller's own issued logins; pass `ListTemporaryLoginsOptions.all()` or `ListTemporaryLoginsOptions.byIssuer("scaler")` with admin permissions.
- `revokeTemporaryLogins(...)` supports `usernames(...)`, `all()`, and `allBy("scaler")`.

### Zero-config worker self-renewal and clock-skew safety

When a `QueueWorker`, `WorkflowWorker`, or `FlowPushSubscription` runs on a client connected with a temporary login issued with `maxSeconds`, the SDK renews it automatically with no worker-side configuration:

1. **Zero overhead for static logins**: clients without a username or authenticated as `default` send zero renewal commands; static non-default users and logins without `MAX` disable renewal silently after one probe (`ACL RENEW <username> TTL 604800`).
2. **Clock-skew-safe scheduling**: the drain decision compares `expiresAtMs >= maxExpiresAtMs` purely on the server clock. Remaining-time estimation uses a 4-tier monotonic (`System.nanoTime()`) hierarchy: server-supplied clock fields if present, live calibration from HTTP `Date` headers (with a conservative 1,000 ms margin) or claimed Flow lease deadlines (`lease_deadline_ms - leaseMs`, immediately rescheduling sooner if needed), anchored monotonic offset, and a bounded skew-safe fallback when idle on native TCP. Delays are randomized across 40%–60% of remaining TTL and clamped to remaining headroom.
3. **Graceful drain**: once `expiresAtMs >= maxExpiresAtMs` (reason `"max_lifetime_reached"`) or credentials are permanently revoked/expired after activation (reason `"revoked_or_expired"`), the worker stops claiming new Flows, hands back unstarted ones when credentials are still valid, lets held Flows finish cleanly, marks `session.isDraining()` true, and fires `onLoginExpiring` once (catching any callback `RuntimeException`).
4. **Transient resilience**: temporary `BUSY`, `REROUTE`, `ERR flow store unavailable`, or network errors retry with exponential backoff (`1s -> 2s -> 4s -> 8s -> 16s`, capped at `30s`). On reconnect, `NativeExecutor` always re-runs `AUTH` and stops immediately on `WRONGPASS`/`NOAUTH` without spinning.

## Test it

- Handlers are plain methods. Test them without a server.
- Test the whole way against a real server: an [embedded node](embedded-node.md) starts in a fraction of a second.
- Stop a worker in the middle of a job once, and see that another one finishes it.

## Before you go live

1. The worker connects again after the server was restarted.
2. A deploy drains, and the platform waits long enough.
3. Every handler may run twice. [The checker](check.md) runs in your CI, and you looked at what it recommends.
4. Every call to another system has a time limit.
5. The retry policy is what you want, and somebody hears about failed Flows.
6. `JsonCodec` everywhere, or the same other codec.
7. TLS, a password for `default`, and a user of its own for each program.
