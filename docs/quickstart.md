# Quickstart

In ten minutes: start a server, put mails in a queue, work on them, let one fail, and look at what happened.

**What it is used for.** Work that must not get lost when a process dies: mails, orders, payments, video encoding, a pipeline of documents. Your Java code does the work. The server remembers every piece of it, hands it to one worker at a time, and gives it to the next worker when one goes away.

You need Java 17 or newer.

## 1. Start a server

There are two, and this SDK talks to both. For this page either is fine.

**ferricstore2** has Flows only (queues, workflows, schedules). It is one program, to download and start:

```bash
VERSION=0.2.13 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
./ferricstore2-v$VERSION-$PLATFORM/ferricstore2 --data-dir ./flows
```

It is ready when it prints `READY port=6388`. From ferricstore2 0.2.14 on, `npx @ferricstore/ferricstore2 --data-dir ./flows` does the same.

**FerricStore** has Flows, and key-value commands too. With Docker:

```bash
docker run --rm -p 127.0.0.1:6388:6388 -e FERRICSTORE_PROTECTED_MODE=false \
  quay.io/ferricstore/ferricstore:0.12.26
```

Both listen on port 6388. `FERRICSTORE_PROTECTED_MODE=false` lets clients in without a password: use it on your own machine only.

## 2. Add the SDK

```xml
<dependency>
  <groupId>io.github.ferricstore</groupId>
  <artifactId>ferricstore-java</artifactId>
  <version>0.9.0</version>
</dependency>
```

For Spring Boot take the [starter](spring-boot.md) instead.

## 3. Put work in, and do it

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.Outcomes;
import com.ferricstore.Queue;
import com.ferricstore.QueueClient;
import com.ferricstore.QueueWorkerResult;
import java.util.Map;

public class Mails {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            Queue mails = new QueueClient(client).queue("send-email");
            mails.enqueue("welcome-ann", Map.of("to", "ann@example.com"));
            mails.enqueue("welcome-bob", Map.of("to", ""));

            QueueWorkerResult done = mails.worker("mailer-1").concurrency(8).runOnce(mail -> {
                String to = (String) mail.payloadAs(Map.class).get("to");
                if (to.isEmpty()) {
                    return Outcomes.fail("no address"); // trying again would not help
                }
                System.out.println("sending a mail to " + to);
                return Map.of("sent", true); // the result, kept with the mail
            });
            System.out.println(done);

            System.out.println(client.get("welcome-ann", null).state());
            System.out.println(client.get("welcome-bob", null).state());
        }
    }
}
```

It prints:

```text
sending a mail to ann@example.com
QueueWorkerResult[claimed=2, completed=1, retried=0, failed=1, released=0]
completed
failed
```

What happened:

- `enqueue` made two **Flows**. A Flow is one piece of work, with a name that you choose. It was on the server's disk before the method returned. Run the program again and nothing is sent twice: the names are taken by mails that ended already.
- The worker **claimed** both. A claimed Flow belongs to one worker for 30 seconds, so ten workers on ten machines never get the same mail at once.
- What the handler returned became the result, and the mail was `completed`. When a handler throws an exception, the mail is tried again after a while; [`Outcomes`](retries-and-errors.md) say something else.

## 4. A worker that keeps running

`runOnce` handles what is there and returns. A service asks again and again, and pauses when there is nothing to do:

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.FerricStoreException;
import com.ferricstore.JsonCodec;
import com.ferricstore.QueueClient;
import com.ferricstore.QueueWorkerSession;

public class Mailer {
    public static void main(String[] args) throws InterruptedException {
        while (true) {
            // A client does not repair a lost connection, so each round here makes a new one.
            try (FerricStoreClient client =
                            FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec());
                    QueueWorkerSession session = new QueueClient(client)
                            .queue("send-email")
                            .worker("mailer-1")
                            .concurrency(8)
                            .openSession(mail -> {
                                System.out.println("sending " + mail.id() + " to " + mail.payload());
                                return "sent";
                            })) {
                while (true) {
                    if (session.runOnce().claimed() == 0) {
                        Thread.sleep(200);
                    }
                }
            } catch (FerricStoreException problem) {
                System.err.println("connecting again soon: " + problem.getMessage());
                Thread.sleep(2_000);
            }
        }
    }
}
```

Start it twice, and the two share the work. Stop one in the middle of a mail, and the other one gets that mail when its 30 seconds are over. Restart the server, and both connect again. [Production](production.md) shows how to stop such a service without that wait.

## 5. See what happened to a Flow

Every change is kept, with its time:

```java
for (Object entry : client.history("welcome-ann", null, 10)) {
    Map<?, ?> fields = (Map<?, ?>) ((List<?>) entry).get(1);
    System.out.println(new String((byte[]) fields.get("event"), StandardCharsets.UTF_8));
}
```

The history, the result and the Flow itself are kept for 7 days after its end, unless you [say otherwise](retries-and-errors.md#a-policy-for-the-whole-type).

## Where to go next

| You want to | Read |
| --- | --- |
| understand Flows, states, leases and partitions | [Concepts](concepts.md) |
| run a queue in earnest | [Queue workers](queue-workers.md), then [Production](production.md) |
| do work in several steps | [Workflows](workflows.md) |
| use Spring Boot | [The Spring Boot starter](spring-boot.md) |
| look something up | [All guides](README.md) |
