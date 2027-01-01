# FerricStore Java SDK

For work that must not get lost when a process dies: mails, orders, payments, video encoding, a pipeline of documents, an agent that waits for a person. Your Java code does the work. The server remembers every piece of it, hands it to one worker at a time, tries again when it fails, and gives it to the next worker when one goes away.

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.Queue;
import com.ferricstore.QueueClient;
import java.util.Map;

public class Welcome {
    public static void main(String[] args) {
        try (FerricStoreClient client =
                FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
            Queue mails = new QueueClient(client).queue("send-email");

            // In the web request: on the server's disk before this returns.
            mails.enqueue("welcome-ann", Map.of("to", "ann@example.com"));

            // In a worker, on this machine or another one.
            mails.worker("mailer-1").concurrency(8).runOnce(mail -> {
                System.out.println("sending a mail: " + mail.payload());
                return "sent";
            });
        }
    }
}
```

The [quickstart](docs/quickstart.md) starts a server and takes you from here in ten minutes.

## Install

Java 17 or newer. Virtual threads for workers need Java 21.

```xml
<dependency>
  <groupId>io.github.ferricstore</groupId>
  <artifactId>ferricstore-java</artifactId>
  <version>0.13.0</version>
</dependency>
```

| Module | For |
| --- | --- |
| `ferricstore-java` | every Java program; it needs no framework |
| `ferricstore-spring-boot-starter` | [Spring Boot](docs/spring-boot.md): inject the client, set it up in `application.yml` |
| `ferricstore-spring-statemachine` | [Spring Statemachine](docs/spring-statemachine.md): let your state machine decide what comes next |

## Server

This SDK targets [ferricstore2](https://github.com/ferricstore/ferricstore2) (`v0.2.18`), a single-binary Rust server for durable Flows (queues, workflows, schedules, governance, temporary logins, push subscriptions, partition/state preferences, worker pools, and S3 archive). Run it standalone or [inside your program](docs/embedded-node.md), and connect over TCP, TLS, or [HTTP/1.1](docs/configuration.md#http).

## What is in the guides

- **Queues** for work with one step: [Queue workers](docs/queue-workers.md) (including [worker pools](docs/queue-workers.md#automatic-partition-assignment-with-worker-pools)), [Push subscriptions](docs/push-subscriptions.md)
- **Workflows** for work with several: [Workflows and states](docs/workflows.md) (including [preferred states](docs/workflows.md#prefer-states-in-a-multi-state-worker)), [children](docs/children.md), [signals](docs/signals.md), [schedules](docs/schedules.md)
- **When things fail**: [Retries and errors](docs/retries-and-errors.md), [Troubleshooting](docs/troubleshooting.md)
- **Find mistakes** in a workflow before it runs: [Check a workflow](docs/check.md)
- **Look into it**: [Queries](docs/queries.md), [History and S3 archive](docs/history.md)
- **Costs and permissions**: [Limits, budgets, circuits, approvals and effects](docs/governance.md)
- **Going live**: [Configuration](docs/configuration.md), [Production](docs/production.md) (including [temporary logins and automatic worker self-renewal](docs/production.md#temporary-logins))

[All guides](docs/README.md). Every class and method has a comment with an example, which your editor shows; the [API documentation](docs/api/index.html) has the same.

## Example programs

In [ferricstore-examples](ferricstore-examples/src/main/java/com/ferricstore/examples), compiled with every build:

| Program | It shows |
| --- | --- |
| `DurableQueueExample` | a queue and its worker |
| `OrderWorkflowExample` | an order that goes through several states |
| `FanoutExample` | one Flow that starts others and waits for them |
| `SignalsExample` | a Flow that waits for something outside |
| `ValueRefsExample` | values that several Flows share |
| `LargePayloadsExample` | documents of several hundred kilobytes |
| `SpringStateMachineWorkflowExample` | the rules of a Spring state machine |

## Take part

[Working on the SDK](docs/development.md), [Contributing](CONTRIBUTING.md), [Changes](CHANGELOG.md), [Security](SECURITY.md).
