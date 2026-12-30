# Check a workflow

A state name with a typing mistake, a `return null`, a step to a state without a handler: such mistakes show only when a Flow gets there, and then it stands still or fails for good. The checker finds them before you run anything. With Maven, in the folder of your project:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.ferricstore.check.Main
```

It reads your code. It never runs it, and needs no server. It comes with `ferricstore-java`, so its version is that of your SDK, and it adds no other library to your project. It needs a JDK, because Java's own compiler reads the code. For Gradle, or as a test, see [below](#gradle-and-tests).

## An example

This workflow has two mistakes:

```java
import com.ferricstore.Outcome;
import com.ferricstore.Outcomes;
import com.ferricstore.Workflow;
import com.ferricstore.WorkflowClient;
import com.ferricstore.WorkflowContext;

final class OrderWorkflow {
    static Workflow register(WorkflowClient flows) {
        return flows.workflow("order", "charge")
                .state("charge", OrderWorkflow::charge)
                .state("pack", OrderWorkflow::pack)
                .state("ship", OrderWorkflow::ship);
    }

    private static Outcome charge(WorkflowContext ctx) {
        return Outcomes.transition("pack");
    }

    private static Outcome pack(WorkflowContext ctx) {
        return Outcomes.transition("shipp");
    }

    private static Outcome ship(WorkflowContext ctx) {
        return null;
    }
}
```

The checker says:

```text
order (src/main/java/OrderWorkflow.java:9)
  charge -> pack
  pack -> shipp
  shipp  (no handler: nothing here moves it on)
  ship -> failed

src/main/java/OrderWorkflow.java:20: error FLOW001: "pack" goes to "shipp", which has no handler
  why: no worker takes a Flow in this state, so it stays there
  fix: write "ship" if that is what you mean, or add a handler for it. If the Flow waits there on purpose, for a signal or another program, add no handler, which would end the wait: mark the line with // flow: external

src/main/java/OrderWorkflow.java:24: error FLOW007: "ship" returns null
  why: null says nothing about what comes next, so the worker fails the Flow for good
  fix: return Outcomes.complete(null) when the work is done, or throw an exception to try again

1 workflow, 2 errors, 0 warnings, 0 recommendations, 0 suppressed, 0 not checked
```

**Read the first part too.** It shows each state and what can follow it. Compare it with what you want the workflow to do: that a refund is missing is something only you can see.

Give it all the code of your program, and not only the file you changed. A handler or a signal in a file that it does not see is missing for it.

## What it tells

An **error** can be shown from the code. A **warning** may be right: look at it and decide. When some of the code cannot be read, an error becomes a warning. A **recommendation** is about work that is [not safe to run twice](#work-that-may-run-twice). It is advice, and never fails a run.

| Code | It means | What to do |
| --- | --- | --- |
| FLOW001 | A Flow goes to a state without a handler, or to one that only the server may put it in, such as `completed`. | Correct the name, add the handler, or return `Outcomes.complete`. When the state [waits](#states-that-wait), say so. |
| FLOW002 | New Flows start in a state without a handler. It points at the workflow, or at the call that starts them, such as `CreateOptions.builder(...).state("chrage")` in another program. Without a state they start in `queued`, and [children](children.md) always do. | Correct the state, or add the handler. |
| FLOW003 | The Flow goes round for ever: nothing on the way completes or fails it. An error when it never waits, and a warning when it does, because a subscription may be made like this. | Return `Outcomes.complete` or `Outcomes.fail` at some point. |
| FLOW004 | A warning: no Flow comes to this state, or its handler never runs because it has a name such as `failed`, where only the server puts a Flow. | Go to it from another state, or change the name. Keep it as long as older Flows may be in it. |
| FLOW005 | A warning: the name of the next state is computed, so it cannot be checked. | Write the names out, with an `if` for each. |
| FLOW006 | A handler makes an outcome with `Outcomes.transition` or another method, and does not return it. A warning when it called a method of yours and returns something else later. | Return it. |
| FLOW007 | A handler returns `null`. The worker then fails the Flow for good. | Return `Outcomes.complete(null)` when the work is done, or throw an exception to try again. |
| FLOW101 | A recommendation: a call that does something each time, such as a `POST`, without an idempotency key. | Send `ctx.id() + ":<state>"` as the key. When the service takes none, reserve an [effect](governance.md#effects-do-something-once). |
| FLOW102 | A recommendation: an idempotency key made with `UUID.randomUUID()`, `Math.random()`, `Instant.now()` or the like. A second run sends another key, so the call counts as a new one. | Make it from `ctx.id()`, so that a second run sends the same key. |
| FLOW103 | A recommendation: SQL that changes a number by an amount, such as `x = x + 1`. For an `INSERT` without a conflict clause it is a question: a unique constraint may protect it, and the checker does not see your tables. | [Save a key](#a-change-in-a-database) in the same transaction as the change. |
| FLOW000 | A warning: a `// flow:` comment that does nothing. | Write it as shown below. |

It follows `Outcomes`, `ctx.step`, `ctx.advance`, waiting for children, signals, `exhaustedTo` of a retry policy, and methods of your own that a handler calls. Names of states may be constants, enums or in a `Map`, and handlers may be lambdas, methods, classes, or made by a method such as `logged(handler)`.

## Work that may run twice

A worker can stop after a handler charged a card and before the Flow moved on. The handler then runs again. FLOW101, FLOW102 and FLOW103 show places where the second run does the work again.

The key is what makes the second run harmless, so it has to be right for the place:

- **The same on each run.** `ctx.id()` and the name of the state are. The attempt, the time and the fencing token are not.
- **Another one for each piece of work.** Two calls in one state need two keys. In a loop, add the id of the item.
- **With the round, when a Flow comes to a state again on purpose**, such as each month. Count the rounds in a [value](payloads-and-values.md#named-values) of the Flow, and add it to the key. Without it, the second month is taken for a repeat and is not billed.
- **With `ctx.partitionKey()`, when you use partitions.** Two of them can have a Flow with the same id.

The `fix:` line says which of these count at that place.

### A change in a database

Save the key in the same transaction as the change, in a column where it is unique. Make the change only when the key was new:

```java
import com.ferricstore.Outcome;
import com.ferricstore.Outcomes;
import com.ferricstore.Workflow;
import com.ferricstore.WorkflowClient;
import com.ferricstore.WorkflowContext;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import javax.sql.DataSource;

/**
 * Takes a cup from the stock once for each order, however often its handler runs. The table "done"
 * has one column, "key", which is unique.
 */
final class Packing {
    private final DataSource shop;

    Packing(DataSource shop) {
        this.shop = shop;
    }

    Workflow register(WorkflowClient flows) {
        return flows.workflow("packing", "pack").state("pack", this::pack);
    }

    private Outcome pack(WorkflowContext ctx) throws SQLException {
        try (Connection db = shop.getConnection()) {
            db.setAutoCommit(false);
            try {
                if (isNew(db, ctx.id() + ":pack")) {
                    takeCup(db);
                }
                db.commit();
            } catch (SQLException | RuntimeException error) {
                db.rollback();
                throw error;
            }
        }
        return Outcomes.complete(null);
    }

    private static boolean isNew(Connection db, String key) throws SQLException {
        try (PreparedStatement save = db.prepareStatement(
                "INSERT INTO done (key) VALUES (?) ON CONFLICT DO NOTHING")) {
            save.setString(1, key);
            return save.executeUpdate() == 1;
        }
    }

    private static void takeCup(Connection db) throws SQLException {
        try (PreparedStatement take = db.prepareStatement(
                "UPDATE stock SET amount = amount - 1 WHERE item = 'cup'")) {
            take.executeUpdate();
        }
    }
}
```

Two transactions would not do: a worker that stops between them has saved the key and not made the change, or the other way round. With Spring, `TransactionTemplate` and `JdbcTemplate` do the same in fewer lines, and the checker reads them as well.

### What it knows

**Calls.** The list is short, so that you can trust what is on it: `POST` and `PATCH` with `java.net.http`, Spring's `RestClient`, `WebClient` and `RestTemplate`, OkHttp, Apache HttpClient and the client of Jakarta REST; what the library of Stripe creates; mail with Jakarta Mail, Spring's `JavaMailSender`, Amazon SES and Resend; messages and calls with Twilio; `chatPostMessage` of Slack. When a method that it cannot look into gets the request, it says nothing: that method may set the key. Interfaces that a library fills in, such as those of Feign and Retrofit, are not known.

**SQL** that is written out in the call, in a constant or in an annotation, for JDBC, `JdbcTemplate`, `JdbcClient`, JPA, Spring Data's `@Query`, MyBatis and Jdbi. Text made with `String.format`, and what an ORM writes by itself, are not read.

It says nothing about calls that run only when `effectReserve` said `reserved`, because they are not made twice. What `ctx.step` runs is checked as well: its result is stored after it ran, and a worker can stop in between.

## States that wait

A Flow that [waits for a person or another system](signals.md) is in a state without a handler, and that is right. When the signal that moves it on is in the code, the checker sees it. When another program sends it, mark the line:

```java
Workflow transfer = new WorkflowClient(client).workflow("transfer", "ask");
transfer.state("ask", ctx ->
        Outcomes.transition("waiting_for_bank")); // flow: external
```

Do not add a handler to such a state to silence the message. A worker would take the Flow at once, and nobody would be waited for. `--external waiting_for_bank` does the same as the comment, for one run.

A wait [with a time limit](signals.md#wait-but-not-for-ever) is different: there the state has a handler, and the Flow goes to it with a time in `TransitionOutcome`. The handler runs when the time has come, unless a signal moves the Flow before.

## Keep a message quiet

```java
Workflow plan = new WorkflowClient(client).workflow("plan", "bill");
plan.state("bill", ctx -> { // flow: ignore FLOW003 until it is cancelled
    long nextMonth = System.currentTimeMillis() + Duration.ofDays(30).toMillis();
    return new TransitionOutcome("bill", null, nextMonth, null);
});
```

The comment names the rules, and counts for its line only. `// flow: ignore FLOW103 the id is unique` says that a table protects itself. The last line of the output says how many messages were kept quiet. For FLOW002, FLOW003 and FLOW004 it belongs on the line that the message points to: the one of the workflow, of the handler, or of the call that starts the Flow.

## Which files it reads

Without a path it reads `src/main/java`, or the folder it runs in when there is none. A path is a Java file or a folder, and there can be several. Folders with tests, such as `src/test`, are not read. When the code of a program is in several modules, name them all:

```bash
mvn -q compile exec:java -pl app -Dexec.mainClass=com.ferricstore.check.Main \
    -Dexec.args="app/src/main/java orders/src/main/java"
```

It looks up what your code uses in the class path. When a library is not there, it names it and goes on: what that library does is not checked. Code that a tool writes while it compiles, such as Lombok, and files in Kotlin are not read.

## Gradle and tests

With Gradle, add a task to `build.gradle.kts`, and run `gradle checkWorkflows`:

```kotlin
tasks.register<JavaExec>("checkWorkflows") {
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "com.ferricstore.check.Main"
}
```

It is a method as well, for a test that runs with your others:

```java
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.ferricstore.check.Main;
import java.util.List;
import org.junit.jupiter.api.Test;

class WorkflowsTest {
    @Test
    void haveNoMistakes() {
        int code = Main.run(List.of("src/main/java"), System.out, System.err);
        assertEquals(0, code);
    }
}
```

## In CI

The exit code is 0 without errors, 1 with errors, and 2 when a file is missing or is no Java. Warnings and recommendations do not fail the run.

```yaml
- uses: actions/setup-java@v5
  with: { distribution: temurin, java-version: 21, cache: maven }
- run: mvn -q -B compile exec:java -Dexec.mainClass=com.ferricstore.check.Main
```

`--json`, given as `-Dexec.args=--json`, writes `workflows`, `errors`, `suppressed` and `not_checked` as numbers, `diagnostics` as a list with `code`, `severity` (`error`, `warning` or `recommendation`), `file`, `line`, `workflow`, `state`, `message`, `why` and `fix`, `unread` as a list with the `file` and `line` of each place that is not checked and `what` is there, and `graph` with the states of each workflow.

## With an AI that writes code

An AI does not know of this command unless you tell it. Put this in the `AGENTS.md` or `CLAUDE.md` of your project:

```markdown
## FerricStore workflows

After each change to a workflow, run
`mvn -q compile exec:java -Dexec.mainClass=com.ferricstore.check.Main`.

1. Compare the states it prints with what the workflow has to do. Look for a step that is missing.
2. Correct each error as its `fix:` line says, and look at each warning. Look at each
   recommendation too: a second run of the handler must not do the work twice. Do what `fix:`
   says when it fits the place. A key that is the same for two payments loses the second one.
3. A state that waits for a signal or a person has no handler. Mark it `// flow: external`. Only
   when the wait has a time limit, go there with a `TransitionOutcome` that has a time, and write
   a handler for what happens when the time is over. This needs no second workflow.
4. When you add `// flow: ignore`, write the reason in the comment and tell me.
5. No errors means that the states fit together. It does not mean that the code is right: run
   the tests as well.
```

## What it cannot tell

- **Whether a step can run twice without harm.** It recommends a key where it knows the call. It does not know every service, does not see your tables, and does not look at the handlers of a [queue](queue-workers.md). No recommendations does not mean that a second run is safe. Give every outside service an [idempotency key](production.md#a-second-run-must-do-no-harm).
- **Whether a key is the right one.** It sees that a call gets a key and that the key stays the same, not that it belongs to this piece of work.
- **Whether the workflow does the right thing.** It knows the way from state to state, not what you want.
- **What is decided while the code runs.** It lists the places where it could not read on under `not checked`, such as a computed name or a method of another library, and shows a `?` as the way on. These are not mistakes: look at them yourself.
- It follows both sides of every `if`, so it may show a way that never happens.

## Next

[Workflows and states](workflows.md) · [Signals](signals.md) · [Troubleshooting](troubleshooting.md)
