package com.ferricstore.check;

import static com.ferricstore.check.Checked.app;
import static com.ferricstore.check.Checked.code;
import static com.ferricstore.check.Checked.contains;
import static com.ferricstore.check.Checked.files;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** FLOW002 in the code that starts Flows, when the handlers are in another program. */
class CheckStartsTest {
    private static final String WORKER =
            """
            static void main() {
                Workflow orders = flows.workflow("order", "charge");
                orders.state("charge", ctx -> Outcomes.transition("ship"));
                orders.state("ship", ctx -> Outcomes.complete(null));
            }
            """;

    private static final String BUILDER = "CreateOptions.builder(\"order-1\", \"order\")";

    private static Checked startedBy(String line) {
        return startedBy(line, WORKER);
    }

    private static Checked startedBy(String line, String worker) {
        String shop = app("static void buy(boolean fast, String some) {\n" + line + "\n}\n");
        return files(
                Map.of(
                        "Worker.java",
                        app(worker).replace("class App", "class Worker"),
                        "Shop.java",
                        shop.replace("class App", "class Shop")));
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            quoteCharacter = '\'',
            value = {
                "flows.workflow(\"order\", \"chrage\").start(\"1\", 1);|chrage"
                        + "|Flows start in \"chrage\", which has no handler|write \"charge\"",
                "flows.workflow(\"order\", null).start(\"1\", 1);|queued"
                        + "|no first state is given, so Flows start in \"queued\", with no handler"
                        + "|such as \"charge\"",
                "client.create(BUILDER.state(\"chrage\").build());|chrage"
                        + "|this starts a Flow of type \"order\" in \"chrage\", which has no handler"
                        + "|write \"charge\"",
                "client.create(BUILDER.build());|queued"
                        + "|this starts a Flow of type \"order\" in \"queued\", which has no handler"
                        + "|.state(\"charge\")",
                "client.enqueue(\"1\", BUILDER.build());|queued"
                        + "|this starts a Flow of type \"order\" in \"queued\", which has no handler"
                        + "|.state(\"charge\")",
                "client.createMany(CreateManyOptions.builder(\"order\", List.of()).build());|queued"
                        + "|this starts a Flow of type \"order\" in \"queued\", which has no handler"
                        + "|.state(\"charge\")",
                "client.startAndClaim(StartAndClaimOptions.builder(\"1\", \"order\", \"chrage\","
                        + " \"w\").build());|chrage"
                        + "|this starts a Flow of type \"order\" in \"chrage\", which has no handler"
                        + "|write \"charge\"",
                "client.flowSchedules().create(\"daily\","
                        + " FlowSchedules.CreateOptions.builder(Map.of(\"type\","
                        + " \"order\")).everyMs(60_000).build());|queued"
                        + "|this starts a Flow of type \"order\" in \"queued\", which has no handler"
                        + "|\"charge\"",
            })
    void aStateWithoutAHandler(String line, String state, String message, String fix) {
        Checked result = startedBy(line.replace("BUILDER", BUILDER));
        Diagnostic one = result.only("FLOW002 error " + state);
        assertEquals("Shop.java", one.file());
        assertEquals(message, one.said().message());
        contains(one.said().fix(), fix);
        result.isAt(one, line.substring(0, 12));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "flows.workflow(\"order\", \"charge\").start(\"1\", 1);",
                "client.create(BUILDER.state(\"ship\").build());",
                "client.create(CreateOptions.builder(\"1\", \"note\").state(\"wriet\").build());",
                "Workflow orders = flows.workflow(\"order\", null);",
                "flows.workflow(\"order\", \"bank\").start(\"1\", 1); // flow: external",
                "client.create(BUILDER.state(\"bank\").build()); // flow: external",
                "client.create(BUILDER.build()); // flow: ignore FLOW002 a script moves it",
                "client.create(BUILDER.state(some).build());",
            })
    void isSilentWhereTheyAreHandled(String line) {
        startedBy(line.replace("BUILDER", BUILDER)).finds();
    }

    @Test
    void isSilentWhenTheOptionsCannotBeRead() {
        startedBy("} static void add(CreateOptions.Builder more) { client.create(more.build());")
                .finds();
    }

    @Test
    void aStateThatAFlowMayStartInIsAWarning() {
        startedBy("client.create(" + BUILDER + ".state(fast ? \"charge\" : \"chrage\").build());")
                .finds("FLOW002 warning chrage");
    }

    @Test
    void aWorkerThatStartsNothingNeedsNoFirstState() {
        String worker = WORKER.replace("\"order\", \"charge\"", "\"order\", null");
        String start = "flows.workflow(\"order\", \"FIRST\").start(\"1\", 1);";
        startedBy(start.replace("FIRST", "charge"), worker).finds();
        startedBy(start.replace("FIRST", "chrage"), worker).finds("FLOW002 error chrage");
        // Nothing comes to "charge" then.
        Diagnostic late =
                startedBy(start.replace("FIRST", "ship"), worker).only("FLOW004 warning charge");
        contains(late.said().why(), "from \"ship\"");
    }

    @Test
    void eachWrongStartOfAnotherProgramIsTold() {
        startedBy(
                        """
                        flows.workflow("order", null).start("1", 1);
                        client.create(BUILDER.build());
                        client.create(BUILDER.state("chrage").build());
                        """
                                .replace("BUILDER", BUILDER))
                .finds("FLOW002 error queued", "FLOW002 error queued", "FLOW002 error chrage");
    }

    @Test
    void oneWrongStartIsToldOnce() {
        code("""
                        static void main() {
                            flows.workflow("order", null).state("charge", ctx -> Outcomes.complete(null));
                            client.create(CreateOptions.builder("1", "order").build());
                        }
                        """)
                .finds("FLOW002 error queued");
    }
}
