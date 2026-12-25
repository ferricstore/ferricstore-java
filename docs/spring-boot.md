# The Spring Boot starter

It gives your application a ready client. Add one dependency and inject `QueueClient`, `WorkflowClient` or `FerricStoreClient`; the settings come from `application.yml`, and Spring closes the connection when the application stops.

Use it in every Spring Boot 4 application. The rest of these guides holds unchanged: only the `FerricStoreClient.connect(...)` falls away.

```xml
<dependency>
  <groupId>io.github.ferricstore</groupId>
  <artifactId>ferricstore-spring-boot-starter</artifactId>
  <version>0.9.0</version>
</dependency>
```

```yaml
ferricstore:
  url: ferric://127.0.0.1:6388
  codec: JSON
```

**Set `codec: JSON`.** The default is `RAW`, which stores a map or a record as text that nothing can read back.

## A complete application

It puts a mail in the queue when a customer signs up, and sends the mails on a thread of its own:

```java
import com.ferricstore.FerricStoreException;
import com.ferricstore.NativeProtocolException;
import com.ferricstore.Queue;
import com.ferricstore.QueueClient;
import com.ferricstore.QueueWorkerSession;
import java.time.Duration;
import java.util.Map;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.LivenessState;
import org.springframework.context.ApplicationContext;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;

@SpringBootApplication
public class MailApplication {
    public static void main(String[] args) {
        SpringApplication.run(MailApplication.class, args);
    }

    /** Stands for a web request: somebody signs up when the application has started. */
    @Bean
    ApplicationRunner firstCustomer(Signup signup) {
        return args -> signup.welcome("ann", "ann@example.com");
    }

    /** Puts work in the queue. Call it from a controller. */
    @Service
    static class Signup {
        private final Queue mails;

        Signup(QueueClient queues) {
            mails = queues.queue("send-email");
        }

        void welcome(String customerId, String address) {
            mails.enqueue("welcome-" + customerId, Map.of("to", address));
        }
    }

    /** Sends the mails for as long as the application runs. */
    @Component
    static class Mailer implements SmartLifecycle {
        private final ApplicationContext application;
        private final QueueWorkerSession session;
        private volatile boolean running;

        Mailer(ApplicationContext application, QueueClient queues) {
            this.application = application;
            session = queues.queue("send-email").worker("mailer-1").concurrency(8).openSession(mail -> {
                System.out.println("sending a mail: " + mail.payload());
                return "sent";
            });
        }

        @Override
        public void start() {
            running = true;
            new Thread(this::work, "mailer").start();
        }

        /** Spring calls this before it closes the client. */
        @Override
        public void stop() {
            running = false;
            session.drain(Duration.ofSeconds(20), "deploy");
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        private void work() {
            try {
                while (running) {
                    try {
                        if (session.runOnce().claimed() == 0) {
                            Thread.sleep(200);
                        }
                    } catch (NativeProtocolException lost) {
                        AvailabilityChangeEvent.publish(application, LivenessState.BROKEN);
                        return;
                    } catch (FerricStoreException problem) {
                        System.err.println("trying again soon: " + problem.getMessage());
                        Thread.sleep(2_000);
                    }
                }
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
```

A workflow works the same way: inject `WorkflowClient`, register the handlers in the constructor, and open the session of `workflow.worker(...)`.

Spring gives each group of beans 30 seconds to stop (`spring.lifecycle.timeout-per-shutdown-phase`), so drain in less.

## When the connection is lost

**The client does not connect again after the server was restarted.** Every command then throws a `NativeProtocolException`, and that stays so until the application starts anew. You can

- let the platform restart the application, as above: `LivenessState.BROKEN` makes the liveness check of Spring Boot Actuator fail, and Kubernetes then starts a new one; or
- use an `http://` or `https://` address. An HTTP client has no connection that can be lost for good.

The connection is made while the application starts. When the server cannot be reached then, the application does not start.

## Every property

| Property | Default | It means |
| --- | --- | --- |
| `ferricstore.url` | `ferric://127.0.0.1:6388` | where the server is: `ferric://`, `ferrics://` (TLS), `http://` or `https://`. User and password of the native protocol belong here |
| `ferricstore.codec` | `RAW` | how payloads and results are stored: `JSON`, `STRING` or `RAW` |

These count only for a native address:

| Property | Default | It means |
| --- | --- | --- |
| `ferricstore.native.max-pending-requests` | `1024` | how many commands may wait for their answer at the same time |

These count only for an HTTP address:

| Property | Default | It means |
| --- | --- | --- |
| `ferricstore.http.username` | none | sign in as this user; needs a password too. The servers want a user over HTTP, unless a gateway signs in for you |
| `ferricstore.http.password` | none | the password. Without a user name it is ignored |
| `ferricstore.http.bearer-token` | none | sign in with a token instead, for a gateway that checks one |
| `ferricstore.http.headers` | none | more headers, as names and values |
| `ferricstore.http.connect-timeout` | `10s` | how long opening a connection may take |
| `ferricstore.http.request-timeout` | `30s` | how long to wait for an answer |
| `ferricstore.http.max-request-bytes` | `1048576` | the largest request, 1 MiB |
| `ferricstore.http.max-response-bytes` | `16777216` | the largest answer, 16 MiB |
| `ferricstore.http.max-batch-items` | `1000` | how many commands one request may carry |
| `ferricstore.http.max-concurrent-requests` | `100` | how many requests at the same time; more of them wait |
| `ferricstore.http.max-pending-requests` | `1000` | how many may wait; one more fails at once |
| `ferricstore.http.redirects` | `ALWAYS` | whether to follow redirects: `ALWAYS`, `NORMAL` or `NEVER`. Your credentials go along |
| `ferricstore.http.compact` | `false` | `true` sends MessagePack in place of JSON, which is smaller |
| `ferricstore.http.allow-insecure-basic-authentication` | `false` | `true` lets a password travel over `http://` |

A server behind a gateway:

```yaml
ferricstore:
  url: https://flows.example.com
  codec: JSON
  http:
    username: orders-worker
    password: ${FERRICSTORE_PASSWORD}
    request-timeout: 5s
    redirects: NEVER
```

## Your own beans

The starter makes these beans, each only if you did not define one yourself: `Codec`, `HttpTransportOptions`, `NativeTransportOptions`, `FerricStoreClient`, `QueueClient` and `WorkflowClient`.

For your own certificate authority, and for every setting that has no property, define the options. The `ferricstore.native` or `ferricstore.http` properties are then not used:

```java
@Configuration
class FlowServerConfiguration {
    @Bean
    NativeTransportOptions flowServerOptions(SSLContext companyCertificates) {
        return NativeTransportOptions.builder().sslContext(companyCertificates).build();
    }

    @Bean
    Codec flowCodec(ObjectMapper mapper) {
        return new JsonCodec(mapper);
    }
}
```

`JsonCodec` takes a Jackson 2 mapper (`com.fasterxml.jackson`). Spring Boot 4 itself uses Jackson 3, so define that mapper as a bean too.

## Test without a server

Replace the client by one that answers from your test:

```java
@Configuration
class NoServer {
    @Bean
    FerricStoreClient ferricStoreClient() {
        return FerricStoreClient.fromExecutor(command -> "OK".getBytes(StandardCharsets.UTF_8));
    }
}
```

For a test of the whole way start an [embedded node](embedded-node.md), and set `ferricstore.url` to its port.

## With Spring Statemachine

When the module `ferricstore-spring-statemachine` is there too, and the application has one `StateMachineFactory`, the starter also makes a `FerricFlowStateMachine`. See [its guide](spring-statemachine.md).
