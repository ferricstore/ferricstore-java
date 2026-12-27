# FerricStore Java SDK

For work that must not get lost when a process dies: mails, orders, payments, video encoding, a pipeline of documents, an agent that waits for a person. Your Java code does the work. The server remembers every piece of it, hands it to one worker at a time, tries again when it fails, and gives it to the next worker when one goes away.

The same client also reaches FerricStore's key-value commands: caches, locks, counters, streams.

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
  <version>0.11.0</version>
</dependency>
```

| Module | For |
| --- | --- |
| `ferricstore-java` | every Java program; it needs no framework |
| `ferricstore-spring-boot-starter` | [Spring Boot](docs/spring-boot.md): inject the client, set it up in `application.yml` |
| `ferricstore-spring-statemachine` | [Spring Statemachine](docs/spring-statemachine.md): let your state machine decide what comes next |

## Two servers

| | Flows: queues, workflows, schedules | Key-value commands |
| --- | --- | --- |
| [ferricstore2](https://github.com/ferricstore/ferricstore2) | yes; also [inside your program](docs/embedded-node.md) | no |
| [FerricStore](https://github.com/ferricstore/ferricstore) | yes | yes |

The SDK talks to both, over TCP, TLS or [HTTP](docs/configuration.md#http).

## What is in the guides

- **Queues** for work with one step: [Queue workers](docs/queue-workers.md)
- **Workflows** for work with several: [Workflows and states](docs/workflows.md), [children](docs/children.md), [signals](docs/signals.md), [schedules](docs/schedules.md)
- **When things fail**: [Retries and errors](docs/retries-and-errors.md), [Troubleshooting](docs/troubleshooting.md)
- **Find mistakes** in a workflow before it runs: [Check a workflow](docs/check.md)
- **Look into it**: [Queries](docs/queries.md), [History](docs/history.md)
- **Costs and permissions**: [Limits, budgets, circuits, approvals and effects](docs/governance.md)
- **Data beside your Flows**: [Key-value stores](docs/key-value.md)
- **Going live**: [Configuration](docs/configuration.md), [Production](docs/production.md)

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
| `StoreUsageExample` | the key-value stores |

## Take part

[Working on the SDK](docs/development.md), [Contributing](CONTRIBUTING.md), [Changes](CHANGELOG.md), [Security](SECURITY.md).
