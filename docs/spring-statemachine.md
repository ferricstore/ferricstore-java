# Spring Statemachine

If your rules about which event is allowed in which state live in a Spring state machine, this module lets that machine decide what a Flow does next. Spring keeps the rules: states, events, guards and actions. FerricStore keeps the work: where each order is, which worker has it, the retries and the history, through crashes and deploys.

Use it when you have such a machine, or when the rules are the hard part. For a handful of steps a [workflow](workflows.md) alone is less to learn.

```xml
<dependency>
  <groupId>io.github.ferricstore</groupId>
  <artifactId>ferricstore-spring-statemachine</artifactId>
  <version>0.10.1</version>
</dependency>
```

It brings Spring Statemachine 4. Add the [starter](spring-boot.md) for a Spring Boot application; without Spring Boot the module works too.

## A complete application

An order is paid and then shipped, and an order without items must not be paid:

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.Workflow;
import com.ferricstore.WorkflowClient;
import com.ferricstore.spring.statemachine.FerricFlowStateMachine;
import com.ferricstore.spring.statemachine.FerricStoreStateMachineContext;
import java.util.List;
import java.util.Map;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.statemachine.StateContext;
import org.springframework.statemachine.config.EnableStateMachineFactory;
import org.springframework.statemachine.config.StateMachineConfigurerAdapter;
import org.springframework.statemachine.config.StateMachineFactory;
import org.springframework.statemachine.config.builders.StateMachineStateConfigurer;
import org.springframework.statemachine.config.builders.StateMachineTransitionConfigurer;

@SpringBootApplication
public class OrderApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderApplication.class, "--ferricstore.codec=JSON");
    }

    /** The rules, as in any application with Spring Statemachine. */
    @Configuration
    @EnableStateMachineFactory
    static class OrderRules extends StateMachineConfigurerAdapter<String, String> {
        @Override
        public void configure(StateMachineStateConfigurer<String, String> states) throws Exception {
            states.withStates().initial("created").state("paid").end("shipped");
        }

        @Override
        public void configure(StateMachineTransitionConfigurer<String, String> transitions)
                throws Exception {
            transitions
                    .withExternal()
                    .source("created").target("paid").event("PAY")
                    .guard(OrderRules::hasItems)
                    .and()
                    .withExternal()
                    .source("paid").target("shipped").event("SHIP")
                    .action(OrderRules::callCarrier);
        }

        private static boolean hasItems(StateContext<String, String> context) {
            Object order = FerricStoreStateMachineContext.workflowContext(context).payload();
            return order instanceof Map<?, ?> fields && fields.containsKey("items");
        }

        private static void callCarrier(StateContext<String, String> context) {
            String id = FerricStoreStateMachineContext.workflowContext(context).id();
            System.out.println("the carrier comes for " + id);
        }
    }

    /** Connects the rules with the Flows: "shipped" ends an order. */
    @Bean
    FerricFlowStateMachine orderFlow(StateMachineFactory<String, String> rules) {
        return FerricFlowStateMachine.builder(rules).completeState("shipped").build();
    }

    @Bean
    ApplicationRunner shop(
            FerricStoreClient client, WorkflowClient workflows, FerricFlowStateMachine orderFlow) {
        return args -> {
            Workflow order = workflows.workflow("order", "created");
            order.state("created", ctx -> orderFlow.apply(ctx, "PAY"));
            order.state("paid", ctx -> orderFlow.apply(ctx, "SHIP", Map.of("tracking", "NP-771")));

            order.start("order-6001", Map.of("items", List.of("lamp")));
            order.start("order-6002", Map.of("note", "nothing in it"));
            while (order.worker("shop-1", null).runOnce() > 0) {
                System.out.println("one round done");
            }
            System.out.println("order-6001 is " + client.get("order-6001", null).state());
            System.out.println("order-6002 is " + client.get("order-6002", null).state());
        };
    }
}
```

`order-6001` ends as `completed`, and `order-6002` as `failed`, because the guard said no. A service runs the worker in a loop: [the starter's guide](spring-boot.md#a-complete-application) shows how.

## What happens with an event

`orderFlow.apply(ctx, "PAY")` takes a fresh machine, puts it into the state the Flow is in, and sends it the event. The state it ends up in decides:

| The machine | The Flow |
| --- | --- |
| goes to an ordinary state | waits in that state for the next claim |
| goes to `completed`, or to a state named with `completeState` | is `completed`. The result is the third argument of `apply`, or `{"state": "shipped"}` |
| goes to `failed`, or to a state named with `failState` | is `failed` |
| goes to a state named with `retryState` | stays in the state it had, waits as its [retry policy](retries-and-errors.md#how-long-it-waits) says, and gets the event again |
| does not accept the event, or stays in its state | is decided by the policy below |

Every state of the machine in which a Flow can wait needs a handler, and the names must be the same on both sides.

## When the event is not allowed

`deniedPolicy` says what a Flow does when a guard says no, or when there is no transition for the event:

| Policy | The Flow |
| --- | --- |
| `FAIL`, the default | is `failed`, with the state and the event in its error |
| `RETRY` | is tried again later. Right for a guard that can say yes later, such as "is it in stock?" |
| `THROW` | the call throws a `FerricStoreException`, so your handler can decide |

```java
FerricFlowStateMachine stock = FerricFlowStateMachine.builder(machines)
        .completeState("shipped")
        .deniedPolicy(DeniedTransitionPolicy.RETRY)
        .build();
```

## Guards and actions

They reach the Flow through `FerricStoreStateMachineContext`: `workflowContext(context)` has the payload, the named values and the [durable steps](workflows.md#do-a-thing-once-durable-steps), `flowRecord(context)` the number of tries, and `client(context)` every other command.

- **An action can run twice**, for example when the worker crashes after it. Give the systems it calls an idempotency key made of the Flow's id.
- **The machine remembers nothing between two events.** Its extended state is empty each time. Keep what a later step needs in the Flow's payload or in a [named value](payloads-and-values.md#named-values).
- Do not configure a persister of Spring Statemachine for these machines: where an order is, is written down in the Flow alone.

## Settings

The module has no properties. With the starter and exactly one `StateMachineFactory`, a `FerricFlowStateMachine` bean with the default states is there without your doing. Define your own, as above, for other states or another policy; or when there are several factories.

A factory for this module has texts for its states and events: `StateMachineFactory<String, String>`.
