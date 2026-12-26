package com.ferricstore.check;

import static com.ferricstore.check.Checked.code;
import static com.ferricstore.check.Checked.contains;
import static com.ferricstore.check.Checked.lacks;
import static com.ferricstore.check.Checked.orders;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** FLOW001 and FLOW002: every state has a handler, and handlers are found wherever they are. */
final class CheckTargetsTest {
    private static final String TYPO = "return Outcomes.transition(\"shipp\");";

    private static final String WAITING =
            """
            static void register() {
                Workflow refunds = flows.workflow("refund", "ask");
                refunds.state("ask", ctx -> {
                    return Outcomes.transition("waiting");
                });
                refunds.state("pay", ctx -> Outcomes.complete(null));
            }
            """;

    private static String signalling(String options) {
        return WAITING
                + """
                static void approve(String id, String where, String to) {
                    client.signal(id, SignalOptions.builder("yes")OPTIONS.build());
                }
                """
                        .replace("OPTIONS", options);
    }

    @Test
    void aTargetWithoutAHandlerIsAnError() {
        Checked result = code(orders(TYPO));
        // Only the typo is told, not that "ship" is never reached: that is the same mistake.
        Diagnostic one = result.only("FLOW001 error charge");
        result.isAt(one, "shipp");
        assertEquals("order", one.workflow());
        assertEquals("App.java", one.file());
        contains(one.said().message(), "\"shipp\"");
        // Whoever corrects it must also hear that a state may wait on purpose.
        contains(one.said().fix(), "write \"ship\"", "// flow: external");
    }

    @Test
    void aWorkflowThatFitsTogetherIsSilent() {
        code(orders(
                        """
                                switch ((String) ctx.payload()) {
                                    case "busy":
                                        return Outcomes.retry("busy");
                                    case "declined":
                                        return Outcomes.fail("declined");
                                    default:
                                        return Outcomes.transition("ship");
                                }
                                """))
                .finds()
                .goes("charge", "ship | failed | retry")
                .goes("ship", "completed");
    }

    @Test
    void aStateThatASignalLeavesNeedsNoHandler() {
        code(signalling(".ifStates(List.of(\"waiting\", \"late\")).transitionTo(\"pay\")"))
                .finds()
                .goes("waiting", "pay");
        code(signalling(".ifState(\"waiting\").transitionTo(\"pay\")"))
                .finds()
                .goes("waiting", "pay");
    }

    @Test
    void theShortSignalCounts() {
        String call =
                WAITING
                        + "static void go(String id) { client.signal(id, \"yes\", \"pay\", null, null,"
                        + " List.of(\"STATE\")); }";
        code(call.replace("STATE", "waiting")).finds().goes("waiting", "pay");
        code(call.replace("STATE", "asked")).finds("FLOW001 error ask");
        code(call.replace("\"yes\", \"pay\"", "\"yes\", null").replace("STATE", "waiting"))
                .finds("FLOW001 error ask");
    }

    @Test
    void aSignalForAnotherStateDoesNotHelp() {
        code(signalling(".ifState(\"asked\").transitionTo(\"pay\")")).finds("FLOW001 error ask");
    }

    @Test
    void aSignalThatOnlyLeavesANoteDoesNotHelp() {
        code(signalling(".ifState(\"waiting\")")).finds("FLOW001 error ask");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                ".ifState(where).transitionTo(to)",
                ".ifStates(List.of(where)).transitionTo(\"pay\")",
                ".transitionTo(\"pay\")"
            })
    void aSignalThatCannotBeReadMakesItAWarning(String options) {
        code(signalling(options)).finds("FLOW001 warning ask");
    }

    @Test
    void aGeneralSignalMethodMattersOnlyForTheStatesItMayGet() {
        Map<String, String> files = new HashMap<>();
        files.put("App.java", Checked.app(WAITING));
        files.put(
                "web/Web.java",
                """
                package web;
                import com.ferricstore.*;
                public class Web {
                    public void move(FerricStoreClient client, String id, String where, String to) {
                        client.signal(id, SignalOptions.builder("moved").ifState(where).transitionTo(to).build());
                    }
                }
                """);
        // Nothing in the files names the state "waiting", so nothing gives it to that method.
        Checked.files(files).finds("FLOW001 error ask");
        files.put("web/Names.java", "package web; class Names { String one = \"waiting\"; }");
        Checked.files(files).finds("FLOW001 warning ask");
    }

    @Test
    void aSignalToAStateThatNothingHandles() {
        // It may be for a Flow of another program that has a state of this name.
        Diagnostic one =
                code(signalling(".ifState(\"waiting\").transitionTo(\"payy\")"))
                        .only("FLOW001 warning waiting");
        contains(one.said().message(), "\"payy\"");
    }

    @Test
    void externalStatesAreNamedInTheCommandOrInTheCode() {
        // Where the Flow goes from "waiting" is not known, so nobody can say that "pay" is not
        // reached.
        code(WAITING, "waiting").finds();
        code(WAITING.replace("\"waiting\");", "\"waiting\"); // flow: external")).finds();
    }

    @Test
    void aStateThatYourOwnLoopClaimsHasAHandler() {
        String robot =
                WAITING
                        + "static void robot() { client.claimDue(ClaimDueOptions.builder(\"TYPE\","
                        + " \"robot\")STATE.build()); }";
        code(robot.replace("TYPE", "refund").replace("STATE", ".state(\"waiting\")")).finds();
        code(robot.replace("TYPE", "refund").replace("STATE", ".states(List.of(\"waiting\"))"))
                .finds();
        code(robot.replace("TYPE", "other").replace("STATE", ".state(\"waiting\")"))
                .finds("FLOW001 error ask");
        // It takes only what is queued, unless it says that it takes everything.
        code(robot.replace("TYPE", "refund").replace("STATE", "")).finds("FLOW001 error ask");
        code(robot.replace("TYPE", "refund").replace("STATE", ".state(null)"))
                .finds("FLOW001 warning ask");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "client.completeAndClaim(CompleteAndClaimOptions.builder(CLAIM).build());",
                "client.openPushSubscription(PushSubscriptionOptions.builder(CLAIM).build());",
                "new QueueClient(client).queue(\"refund\", \"waiting\");"
            })
    void otherWaysToClaimCountAsWell(String call) {
        String claim = "ClaimDueOptions.builder(\"refund\", \"robot\").state(\"waiting\").build()";
        code(WAITING + "static void robot() { " + call.replace("CLAIM", claim) + " }").finds();
    }

    @ParameterizedTest
    @ValueSource(strings = {"completed", "failed", "cancelled", "running"})
    void theServerRefusesAMoveToOneOfItsOwnStates(String state) {
        String start =
                "client.create(CreateOptions.builder(\"a\", \"order\").state(\"ship\").build());";
        for (String line :
                List.of(
                        "return Outcomes.transition(\"" + state + "\");",
                        "ctx.advance(\"" + state + "\"); throw new IllegalStateException();")) {
            Diagnostic one = code(orders(line, start)).only("FLOW001 error charge");
            contains(one.said().message(), "refuses");
            contains(one.said().fix(), "write ");
        }
    }

    private static String photos(String failure, String options) {
        return """
            static String setting() { return System.getenv("A"); }
            static void register() {
                flows.workflow("photo", "split")
                    .state("split", ctx -> WaitForChildrenOutcome
                        .builder(List.of(), "resizing", "publish", "FAILURE")OPTIONS.build())
                    .state("publish", ctx -> Outcomes.complete(null));
            }
            """
                .replace("FAILURE", failure)
                .replace("OPTIONS", options);
    }

    @Test
    void childrenMayEndTheirParent() {
        code(photos("failed", ""))
                .finds()
                .goes("split", "resizing")
                .goes("resizing", "publish | failed")
                .goes("publish", "completed");
    }

    @Test
    void childrenThatLeadToAStateWithoutAHandler() {
        Diagnostic one = code(photos("give_up", "")).only("FLOW001 error resizing");
        contains(one.said().message(), "\"give_up\"");
        code("""
                        static void register() {
                            flows.workflow("photo", "split")
                                .state("split", ctx -> Outcomes.waitForChildren(List.of(), "resizing", "publish", "lost"))
                                .state("publish", ctx -> Outcomes.complete(null));
                        }
                        """)
                .finds("FLOW001 error resizing");
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                ".onChildFailed(\"ignore\")                       | false",
                ".onChildFailed(\"ignore\").waitMode(\"all\")     | false",
                ".onChildFailed(\"fail_parent\")                  | true",
                // When every child failed.
                ".onChildFailed(\"ignore\").waitMode(\"any\")     | true",
                ".onChildFailed(setting())                        | true",
                ".onChildFailed(\"ignore\").waitMode(setting())   | true"
            })
    void theStateAfterAFailedChildCountsOnlyWhenAFlowCanComeThere(String options, boolean counts) {
        code(photos("lost", options))
                .finds(counts ? new String[] {"FLOW001 error resizing"} : new String[0]);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "return Outcomes.transition(\"shipp\", 1);",
                "return new TransitionOutcome(\"shipp\", null, null, null);",
                "TransitionOutcome next = Outcomes.transition(\"shipp\"); return next;",
                "var next = Outcomes.transition(\"shipp\"); return next;",
                "final Outcome next; next = Outcomes.transition(\"shipp\"); return next;",
                "return (Outcome) Outcomes.transition(\"shipp\");",
                "Supplier<Outcome> make = () -> Outcomes.transition(\"shipp\"); return make.get();",
                "return Optional.<Outcome>of(Outcomes.transition(\"shipp\")).get();",
                "return ctx.payload() == null ? Outcomes.transition(\"shipp\") : Outcomes.transition(\"shipp\");",
                "return switch (1) { default -> Outcomes.transition(\"shipp\"); };",
                "return switch (1) { default -> { yield Outcomes.transition(\"shipp\"); } };"
            })
    void everyWayToMakeATransition(String body) {
        code(orders(body)).finds("FLOW001 error charge");
    }

    @Test
    void movesOfTheClientAreSomethingElse() {
        code(orders(
                        """
                                client.transition(TransitionOptions.builder(ctx.id(), "charge", "shipp", "t", 1).build());
                                throw new IllegalStateException();
                                """))
                .finds();
    }

    @Test
    void namesOfStatesMayBeConstantsOrEnums() {
        Map<String, String> files = new HashMap<>();
        files.put(
                "states/States.java",
                """
                package states;
                public final class States {
                    public static final String CHARGE = "charge";
                    public static final String PARTS = "pack" + "_parts";
                    public enum More {
                        SHIP("ship"), PACK("pack");
                        private final String text;
                        More(String text) { this.text = text; }
                        public String text() { return text; }
                        public String low() { return name().toLowerCase(Locale.ROOT); }
                    }
                }
                """
                        .replace("Locale", "java.util.Locale"));
        String app =
                """
                import states.States;
                import states.States.More;
                static void main() {
                    Workflow orders = flows.workflow("order", States.CHARGE);
                    orders.state(States.CHARGE, ctx -> Outcomes.transition(More.PACK.text()));
                    orders.state("pack", ctx -> Outcomes.transition(States.PARTS));
                    orders.state("pack_parts", ctx -> Outcomes.transition(More.SHIP.low()));
                }
                """;
        files.put("App.java", Checked.app(app));
        Diagnostic one = Checked.files(files).only("FLOW001 error pack_parts");
        contains(one.said().message(), "\"ship\"");
    }

    @Test
    void twoProgramsMayShareTheStatesOfAType() {
        Checked.files(
                        Map.of(
                                "cashier/Cashier.java",
                                        part("Cashier", "charge", "Outcomes.transition(\"ship\")"),
                                "packer/Packer.java",
                                        part("Packer", "ship", "Outcomes.complete(null)")))
                .finds();
    }

    private static String part(String name, String state, String next) {
        return "package "
                + name.toLowerCase(java.util.Locale.ROOT)
                + ";\n"
                + "import com.ferricstore.*;\n"
                + "class "
                + name
                + " { static void register(WorkflowClient flows) {\n"
                + "flows.workflow(\"order\", \"charge\").state(\""
                + state
                + "\", ctx -> "
                + next
                + "); } }";
    }

    @Test
    void twoWorkflowsMayHaveTheSameName() {
        Checked result =
                code("""
                                static void first() {
                                    Workflow one = flows.workflow("a", "one");
                                    one.state("one", ctx -> Outcomes.transition("two"));
                                    one.state("two", ctx -> Outcomes.complete(null));
                                }
                                static void second() {
                                    Workflow one = flows.workflow("b", "other");
                                    one.state("other", ctx -> Outcomes.complete(null));
                                }
                                """)
                        .finds();
        assertEquals(2, result.report().workflows().size());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "one().state(\"one\", App::nowhere);",
                "one().state(\"one\", ctx -> nowhere(ctx));",
                "new Orders(one()).register();",
                "one().state(\"one\", new Maker(\"nowhere\").handler());",
                "one().state(\"one\", new Maker(\"nowhere\"));",
                "one().state(\"one\", logged(App::nowhere));",
                "WorkflowHandler handler = App::nowhere; one().state(\"one\", handler);",
                "one().state(\"one\", (WorkflowHandler) App::nowhere);",
                "one().state(\"one\", new WorkflowHandler() { public Outcome handle(WorkflowContext ctx) {"
                        + " return Outcomes.transition(\"nowhere\"); } });",
                "one().stateAsync(\"one\", ctx -> CompletableFuture.completedFuture(nowhere(ctx)));",
                "Workflow made = one(); Map.<String, WorkflowHandler>of(\"one\", App::nowhere).forEach(made::state);",
                "Workflow made = one(); Map.<String, WorkflowHandler>of(\"one\", App::nowhere)"
                        + ".forEach((state, handler) -> made.state(state, handler));",
                "Workflow made = one(); for (Map.Entry<String, WorkflowHandler> each :"
                        + " Map.<String, WorkflowHandler>of(\"one\", App::nowhere).entrySet())"
                        + " made.state(each.getKey(), each.getValue());",
                "Workflow made = one(); Map<String, WorkflowHandler> all = new HashMap<>();"
                        + " all.put(\"one\", App::nowhere); all.forEach(made::state);",
                "Workflow made = one(); for (Step each : List.of(new Step(\"one\", App::nowhere)))"
                        + " made.state(each.state(), each.run());",
                "Workflow made = one(); for (Named each : Named.values()) made.state(each.text, each.run);",
                "Workflow made = one(); List.of(new Step(\"one\", App::nowhere))"
                        + ".forEach(each -> made.state(each.state(), each.run()));"
            })
    void everyWayToRegisterAHandler(String line) {
        String orders =
                """
                static class Orders {
                    private final Workflow orders;
                    Orders(Workflow orders) { this.orders = orders; }
                    void register() { orders.state("one", this::one); }
                    private Outcome one(WorkflowContext ctx) { return nowhere(ctx); }
                }
                """;
        Checked result =
                code(
                        (line.contains("Orders") ? orders : "")
                                + """
                        static Outcome nowhere(WorkflowContext ctx) { return Outcomes.transition("nowhere"); }
                        static Workflow one() { return flows.workflow("made", "one"); }
                        record Step(String state, WorkflowHandler run) {}
                        enum Named {
                            ONE("one", App::nowhere);
                            final String text;
                            final WorkflowHandler run;
                            Named(String text, WorkflowHandler run) { this.text = text; this.run = run; }
                        }
                        static class Maker implements WorkflowHandler {
                            private final String to;
                            Maker(String to) { this.to = to; }
                            WorkflowHandler handler() { return ctx -> Outcomes.transition(to); }
                            public Outcome handle(WorkflowContext ctx) { return Outcomes.transition(to); }
                        }
                        static WorkflowHandler logged(WorkflowHandler next) {
                            return ctx -> { System.out.println(ctx.id()); return next.handle(ctx); };
                        }
                        static void main() {
                            LINE
                        }
                        """
                                        .replace("LINE", line));
        result.finds("FLOW001 error one").notChecked(0);
        assertEquals(1, result.report().workflows().size());
        assertEquals(2, result.report().workflows().get(0).states().size());
        assertTrue(result.report().workflows().get(0).isComplete());
    }

    @Test
    void theLastHandlerOfAStateIsTheOneThatRuns() {
        code("""
                        static void main() {
                            flows.workflow("order", "charge")
                                .state("charge", ctx -> Outcomes.transition("lost"))
                                .state("charge", ctx -> Outcomes.complete(null));
                        }
                        """)
                .finds()
                .goes("charge", "completed");
    }

    @Test
    void handlersWithNamesThatCannotBeReadMakeItAWarning() {
        code("""
                        static void add(Map<String, WorkflowHandler> handlers) {
                            Workflow orders = flows.workflow("order", "charge");
                            orders.state("charge", ctx -> Outcomes.transition("ship"));
                            handlers.forEach(orders::state);
                        }
                        """)
                .finds("FLOW001 warning charge")
                .notChecked(1);
    }

    @Test
    void aWorkflowMayBeGivenToMethodsThatAddHandlers() {
        String parts =
                """
                static Outcome ship(WorkflowContext ctx) { return Outcomes.complete(null); }
                static void addShipping(Workflow workflow) { workflow.state("ship", App::ship); }
                static void addAll(Workflow workflow) { addShipping(workflow); }
                static void main() {
                    Workflow orders = flows.workflow("order", "charge");
                    Workflow returns = flows.workflow("return", "ship");
                    orders.state("charge", ctx -> Outcomes.transition("ship"));
                    addAll(orders);
                    addShipping(returns);
                }
                """;
        code(parts).finds().notChecked(0);
        code(parts.replace("state(\"ship\"", "state(\"shipping\""))
                .finds("FLOW002 error ship", "FLOW001 error charge");
    }

    @Test
    void aPartOfAWorkflowFromElsewhere() {
        Checked result =
                code("""
                                static void main() {
                                    Workflow workflow = elsewhere.Library.workflow();
                                    workflow.state("one", ctx -> Outcomes.transition("two"));
                                    workflow.state("other", ctx -> Outcomes.complete(null));
                                }
                                """)
                        .finds("FLOW001 warning one")
                        .notChecked(1);
        contains(result.report().unread().get(0).what(), "which workflow this is");
        code("""
                        static void add(Workflow workflow) {
                            workflow.state("one", ctx -> Outcomes.transition("two"));
                        }
                        """)
                .finds("FLOW001 warning one")
                .notChecked(1);
    }

    @Test
    void aSignalToAStateOfTheServerIsAnError() {
        Checked result =
                code(signalling(".ifState(\"waiting\").transitionTo(\"cancelled\")"))
                        .finds("FLOW004 warning pay", "FLOW001 error waiting");
        contains(result.report().diagnostics().get(1).said().message(), "refuses");
    }

    @Test
    void aNameThatMayBeOneOfTheServerIsAWarning() {
        code("static final Map<String, String> ENDS = Map.of(\"yes\", \"ship\", \"no\","
                        + " \"completed\");"
                        + orders("return Outcomes.transition(ENDS.get(ctx.id()));"))
                .finds("FLOW001 warning charge");
    }

    @Test
    void aWaitWithATimeLimitNeedsAHandler() {
        String body = "return new TransitionOutcome(\"waiting\", null, 5L, null);";
        Diagnostic one =
                code(WAITING.replace("return Outcomes.transition(\"waiting\");", body))
                        .only("FLOW001 error ask");
        contains(one.said().fix(), "when the time has come");
        lacks(one.said().fix(), "external");
    }

    // FLOW002: the state a Flow starts in

    @Test
    void aFirstStateWithoutAHandler() {
        Checked result =
                code(
                        orders("return Outcomes.complete(null);")
                                .replace("\"order\", \"charge\"", "\"order\", \"chrage\""));
        Diagnostic one = result.only("FLOW002 error chrage");
        result.isAt(one, "chrage");
        contains(one.said().fix(), "write \"charge\"");
    }

    @Test
    void aFlowStartsInQueuedWhenNothingIsSaid() {
        String code =
                """
                static void main() {
                    flows.workflow("order", null).state("STATE", ctx -> Outcomes.complete(null));
                }
                """;
        Diagnostic one = code(code.replace("STATE", "charge")).only("FLOW002 error queued");
        contains(one.said().message(), "no first state is given", "\"queued\"");
        contains(one.said().fix(), "\"charge\"");
        code(code.replace("STATE", "queued")).finds();
    }

    @Test
    void aFirstStateMayWaitForASignal() {
        code("""
                        static void main() {
                            Workflow orders = flows.workflow("order", "unpaid");
                            orders.state("ship", ctx -> Outcomes.complete(null));
                            client.signal("order-1",
                                SignalOptions.builder("paid").ifState("unpaid").transitionTo("ship").build());
                        }
                        """)
                .finds();
    }

    @Test
    void aProgramThatOnlyStartsFlowsNeedsNoHandlers() {
        Checked result =
                code("static void main() { flows.workflow(\"order\", \"charge\").start(\"a\", 1); }")
                        .finds();
        contains(result.report().asText(), "no workflow found in 1 file: nothing was checked");
    }

    @Test
    void childrenAlwaysStartInQueued() {
        String code =
                """
                static void main() {
                    Workflow films = flows.workflow("film", "start");
                    Workflow scenes = flows.workflow("scene", "render");
                    films.state("start", ctx -> Outcomes.waitForChildren(
                        List.of(new ChildSpec(ctx.id() + ":1", "scene", null)), "rendering", "join", "join"));
                    films.state("join", ctx -> Outcomes.complete(null));
                    scenes.state("render", ctx -> Outcomes.complete(null));
                }
                """;
        Diagnostic one = code(code).only("FLOW002 error queued");
        contains(one.said().message(), "children", "\"scene\"");
        contains(one.said().fix(), "\"render\"", "\"queued\"");
        code(code.replace("\"render\"", "\"queued\"")).finds();
        code(code.replace("\"scene\", null)", "ctx.id(), null)")).finds();
    }
}
