# Testing

Test queues and workflows against a real server, not against a mock: a mock agrees with whatever you believed. A real one starts in a moment, for one test class, and leaves nothing behind.

Here are a workflow and its test, with JUnit, in one file:

```java
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.ferricstore.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Takes the services it calls as parameters, so that a test can pass its own. */
class Orders {
    static Workflow workflow(FerricStoreClient client, Consumer<String> charge) {
        Workflow orders = new WorkflowClient(client).workflow("order", "charge");
        orders.state("charge", ctx -> {
            charge.accept(ctx.id());
            return Outcomes.transition("ship");
        });
        orders.state("ship", ctx -> Outcomes.complete(Map.of("parcel", "ZX-81")));
        return orders;
    }
}

class OrdersTest {
    @TempDir static Path data;
    static Process node;
    static FerricStoreClient client;

    @BeforeAll
    static void startNode() throws IOException {
        String binary = System.getenv().getOrDefault("FERRICSTORE_BINARY", "ferricstore2");
        node = new ProcessBuilder(binary, "--host", "127.0.0.1", "--port", "0",
                        "--data-dir", data.toString(), "--stop-with-stdin", "true",
                        "--client-clock", "true")
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        String ready = node.inputReader().readLine(); // READY port=53124 shards=8
        if (ready == null) {
            throw new IOException("the node did not start, see the error above");
        }
        String port = ready.replaceFirst("^READY port=(\\d+).*", "$1");
        client = FerricStoreClient.connect("ferric://127.0.0.1:" + port, new JsonCodec());
    }

    @AfterAll
    static void stopNode() throws IOException, InterruptedException {
        if (client != null) {
            client.close();
        }
        node.getOutputStream().close(); // the node stops when its standard input closes
        node.waitFor();
    }

    @Test
    void anOrderIsChargedOnce() {
        List<String> charged = new ArrayList<>();
        Workflow orders = Orders.workflow(client, charged::add);
        orders.start("order-7", null);

        WorkflowWorker worker = orders.worker("test", null);
        while (worker.runOnce() > 0) {}

        assertEquals("completed", client.get("order-7", null).state());
        assertEquals(List.of("order-7"), charged);
    }
}
```

[Get the binary](embedded-node.md#get-the-binary) says where `ferricstore2` comes from. The tests below go into the same class, and need no other imports.

## Drive the workers yourself

A session runs until you close it, which a test does not want. `runOnce()` goes through the states once, handles the Flows that are ready, and returns how many it handled. Repeat it until it returns 0, as above: then nothing is ready any more.

## See the error

A worker turns an exception of a handler into another try, and keeps the error with the Flow. Read it there:

```java
@Test
void aFailedChargeIsTriedAgain() {
    Workflow orders = Orders.workflow(client, order -> {
        throw new IllegalStateException("the bank is closed");
    });
    orders.start("order-8", null);
    orders.worker("test", null).runOnce();

    FlowRecord order = client.get("order-8", null);
    assertEquals("charge", order.state());
    String error = new String((byte[]) order.raw().get("error_ref"), StandardCharsets.UTF_8);
    assertEquals(
            Map.of("message", "the bank is closed", "type", "java.lang.IllegalStateException"),
            client.valueMGet(List.of(error)).get(0));
}
```

An `AssertionError` is not tried again: `runOnce()` throws it, so an assertion in a handler fails the test.

The next try comes after about a second. To see it at once, give the type a [policy](retries-and-errors.md#a-policy-for-the-whole-type) without a wait:

```java
@Test
void theSecondTrySucceeds() {
    client.installPolicy("mail", FlowPolicyOptions.builder()
            .retry(new RetryPolicy(3, "fixed", 0L, 0L, 0, null))
            .build());
    List<String> tries = new ArrayList<>();
    Workflow mails = new WorkflowClient(client).workflow("mail", "send");
    mails.state("send", ctx -> {
        tries.add(ctx.id());
        return tries.size() == 1 ? Outcomes.retry("the server is busy") : Outcomes.complete("sent");
    });
    mails.start("mail-1", null);

    while (mails.worker("test", null).runOnce() > 0) {}
    assertEquals("completed", client.get("mail-1", null).state());
    assertEquals(2, tries.size());
}
```

## Skip the waiting

A reminder after an hour, tested in a moment. Because the node was started with `--client-clock true`, it believes the time you give. Claim now, and claim with a time that is an hour ahead:

```java
@Test
void theReminderComesAfterAnHour() {
    long inAnHour = System.currentTimeMillis() + Duration.ofHours(1).toMillis();
    Workflow trials = new WorkflowClient(client).workflow("trial", "started");
    trials.state("started", ctx -> new TransitionOutcome("remind", null, inAnHour, null));
    trials.state("remind", ctx -> Outcomes.complete(null));
    trials.start("trial-1", null);
    trials.worker("test", null).runOnce();

    ClaimDueOptions.Builder reminders = ClaimDueOptions.builder("trial", "test").state("remind");
    assertEquals(0, client.claimJobs(reminders.build()).size());
    assertEquals(1, client.claimJobs(reminders.nowMs(inAnHour + 1).build()).size());
}
```

Without this flag the node goes by its own clock and ignores `nowMs`. Never set it for real work.

A worker has no such setting: it always claims what is due now. To run the later handler too, give your workflow the wait as a parameter, and pass a short one in the test.

## Give each test its own data

- One node for a test class is enough. Use another id or another partition in every test.
- On a server that several people use, put something random into the type, so that two runs do not take each other's jobs.

## Test the crash

What happens when a worker dies in the middle? Claim a job, do not finish it, and let the lease run out:

```java
@Test
void aJobOfADeadWorkerComesBack() throws InterruptedException {
    client.create(CreateOptions.builder("welcome-ann", "email").build());
    client.claimJobs(ClaimDueOptions.builder("email", "crashed").leaseMs(1_000).build());
    Thread.sleep(1_100);

    List<ClaimedItem> again = client.claimJobs(ClaimDueOptions.builder("email", "next").build());
    assertEquals("welcome-ann", again.get(0).id());
}
```

Then call your handler twice for the same job, and look whether anything happened twice that must not. [A second run must do no harm](production.md#a-second-run-must-do-no-harm) shows how to prevent it.

## Next

- [Check a workflow](check.md): what can be found without running it.
- [An embedded node](embedded-node.md): the same node inside a program that you ship.
