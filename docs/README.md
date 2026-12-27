# Guides

New here? Read the [quickstart](quickstart.md), then [Concepts](concepts.md).

## Build something

| You want to | Read |
| --- | --- |
| start a server, put work in, do it | [Quickstart](quickstart.md) |
| know what Flow, state, lease and partition mean | [Concepts](concepts.md) |
| do work with one step, such as sending mails | [Queue workers](queue-workers.md) |
| do work with several steps, such as an order | [Workflows and states](workflows.md) |
| say what happens when work fails | [Retries and errors](retries-and-errors.md) |
| pass data between steps, or keep large data | [Payloads, named values and large values](payloads-and-values.md) |
| split work up and join it again | [Children](children.md) |
| wait for a payment, a person or a webhook | [Signals](signals.md) |
| do something at a time, or again and again | [Schedules](schedules.md) |
| hold back calls, spend within a budget, ask a person first | [Limits, budgets, circuits, approvals and effects](governance.md) |
| get work the moment it is there | [Push subscriptions](push-subscriptions.md) |

## Look into it

| You want to | Read |
| --- | --- |
| find and count Flows | [Queries](queries.md) |
| see what happened to one, and run it again | [History](history.md) |
| find mistakes in a workflow before you run it | [Check a workflow](check.md) |
| find out why something does not work | [Troubleshooting](troubleshooting.md) |

## Run it

| You want to | Read |
| --- | --- |
| choose an address, TLS, sign-in, timeouts and a codec | [Connecting and configuring](configuration.md) |
| go live with a worker service | [Production](production.md) |
| run the server inside your own program, or in tests | [An embedded node](embedded-node.md) |

## With Spring

| You want to | Read |
| --- | --- |
| inject a client that is set up in `application.yml` | [The Spring Boot starter](spring-boot.md) |
| let a Spring state machine decide what comes next | [Spring Statemachine](spring-statemachine.md) |

## Beside your Flows

| You want to | Read |
| --- | --- |
| cache, count, lock, or keep lists and streams | [Key-value stores](key-value.md) |

## Reference

- [API documentation](api/index.html), generated at each release. Your editor shows the same texts.
- [Example programs](../ferricstore-examples/src/main/java/com/ferricstore/examples).
- [Why the SDK is made the way it is](design.md), and [how it compares with the Python SDK](python-parity.md).
- [Working on the SDK itself](development.md), and its [benchmarks](benchmark.md).
