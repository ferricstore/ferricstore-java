package com.ferricstore.check;

import static com.ferricstore.check.Checked.agent;
import static com.ferricstore.check.Checked.code;
import static com.ferricstore.check.Checked.contains;
import static com.ferricstore.check.Checked.lacks;
import static com.ferricstore.check.Checked.state;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** FLOW003 to FLOW007: what a handler does with its Flow, and where that leads. */
final class CheckWaysTest {
    private static final String DONE = "return Outcomes.complete(null);";
    private static final String AGAIN = "return Outcomes.transition(\"think\");";

    private static String to(String state) {
        return "return Outcomes.transition(\"" + state + "\");";
    }

    // FLOW003: no way to an end

    @Test
    void aLoopThatNeverWaitsIsAnError() {
        Diagnostic one =
                code("""
                                static void main() {
                                    flows.workflow("agent", "begin")
                                        .state("begin", ctx -> Outcomes.transition("think"))
                                        .state("think", ctx -> Outcomes.transition("act"))
                                        .state("act", ctx -> Outcomes.transition("think"));
                                }
                                """)
                        .only("FLOW003 error think");
        // One loop, one message, and none about "begin", which only leads there.
        contains(one.said().message(), "\"act\"");
    }

    @Test
    void aLoopThatWaitsMayBeMeant() {
        Diagnostic one =
                code(agent("return new TransitionOutcome(\"think\", null, 5L, null);"))
                        .only("FLOW003 warning think");
        contains(one.said().fix(), "// flow: ignore FLOW003");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                DONE,
                "return Outcomes.fail(\"no\");",
                "return Outcomes.retry(\"later\");",
                "return Outcomes.release(\"busy\");",
                "throw new IllegalStateException();",
                "System.exit(1);",
                "return elsewhere.Library.choose(ctx);",
                "return Outcomes.transition(elsewhere.Library.next(ctx.payload()));",
                "client.complete(CompleteOptions.builder(ctx.id(), \"t\", 1).build()); throw new Error();",
                "return Outcomes.transition(\"waiting\"); // flow: external"
            })
    void aLoopWithAWayOut(String out) {
        List<String> found =
                code(agent("if (ctx.payload() != null) {\n" + out + "\n}\n" + AGAIN)).found();
        assertEquals(List.of(), found.stream().filter(each -> each.contains("FLOW003")).toList());
    }

    @Test
    void aWrapperOfYourOwnMayBeTheWayOut() {
        String code =
                agent(AGAIN)
                                .replace("(\"think\", ctx ->", "(\"think\", atMost(3, ctx ->")
                                .replace("\n    });", "\n    }));")
                        + """
                        static WorkflowHandler atMost(int times, WorkflowHandler next) {
                            return ctx -> {
                                if (ctx.payload().equals(times)) { WAY }
                                return next.handle(ctx);
                            };
                        }
                        """;
        code(code.replace("WAY", DONE)).finds().notChecked(0);
        code(code.replace("WAY", "System.out.println(times);")).finds("FLOW003 error think");
        code("static void main() { flows.workflow(\"agent\", \"think\").state(\"think\","
                        + " elsewhere.Library.limit(ctx -> { "
                        + AGAIN
                        + " })); }")
                .finds()
                .notChecked(1);
    }

    @Test
    void aSignalIsAWayOutOfALoop() {
        code(agent(
                        AGAIN,
                        state("stop", DONE),
                        "client.signal(\"a\", SignalOptions.builder(\"stop\")"
                                + ".ifState(\"think\").transitionTo(\"stop\").build());"))
                .finds();
    }

    // FLOW004: a state that is never reached

    @Test
    void aStateThatNothingLeadsTo() {
        // "ship" is not reached because "pack" is not: that is told once.
        code(agent(DONE, state("pack", to("ship")), state("ship", DONE)))
                .finds("FLOW004 warning pack");
    }

    @Test
    void theStepsOfAnotherWorkflowSayNothingAboutThisOne() {
        code(agent(
                        DONE,
                        state("invoice", DONE),
                        """
                                flows.workflow("trip", "flight")
                                    .state("flight", ctx -> { ctx.advance("hotel"); return Outcomes.complete(null); })
                                    .state("hotel", ctx -> Outcomes.complete(null));
                                """))
                .finds("FLOW004 warning invoice");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "client.installPolicy(\"agent\", FlowPolicyOptions.builder()"
                        + ".retry(new RetryPolicy(1, null, null, null, null, \"help\")).build());",
                "client.signal(\"a\", SignalOptions.builder(\"b\").ifState(\"think\").transitionTo(\"help\").build());",
                "client.signal(\"a\", SignalOptions.builder(\"b\").ifState(\"think\")"
                        + ".transitionTo(System.getenv(\"A\")).build());",
                "client.signal(\"a\", SignalOptions.builder(\"b\").transitionTo(\"help\").build());",
                "client.startAndClaim(StartAndClaimOptions.builder(\"a\", \"agent\", \"help\", \"w\").build());",
                "client.create(CreateOptions.builder(\"a\", \"agent\").state(\"help\").build());",
                "client.enqueue(\"a\", CreateOptions.builder(\"\", \"agent\").state(\"help\").build());",
                "client.createMany(CreateManyOptions.builder(\"agent\", List.of()).state(\"help\").build());",
                "client.transition(TransitionOptions.builder(\"a\", \"think\", \"help\", \"t\", 1).build());",
                "client.transitionMany(TransitionManyOptions.builder(\"think\", \"help\", List.of()).build());",
                "client.flowSteps().continueStep(FlowSteps.ContinueOptions"
                        + ".builder(\"a\", \"t\", 1, \"think\", \"help\").build());",
                "client.flowSteps().runMany(FlowSteps.RunManyOptions.builder(\"agent\", List.of())"
                        + ".states(List.of(\"help\")).build());",
                "client.flowSchedules().create(\"s\", FlowSchedules.CreateOptions"
                        + ".builder(Map.of(\"type\", \"agent\", \"state\", \"help\")).build());",
                "CreateOptions.Builder options = CreateOptions.builder(\"a\", \"agent\");"
                        + " options.state(\"help\"); client.create(options.build());",
                "new QueueClient(client).queue(\"agent\", \"help\");"
            })
    void theOtherWaysIntoAState(String line) {
        code(agent(DONE, state("help", DONE), line)).finds();
    }

    @Test
    void aStartOfAnotherTypeSaysNothing() {
        code(agent(
                        DONE,
                        state("help", DONE),
                        "client.create(CreateOptions.builder(\"a\", \"other\").state(\"help\").build());",
                        "client.flowSchedules().create(\"s\", FlowSchedules.CreateOptions"
                                + ".builder(Map.of(\"type\", \"other\")).build());"))
                .finds("FLOW004 warning help");
    }

    @Test
    void usedUpRetriesLeadToAState() {
        String code =
                """
                static final RetryPolicy PATIENT = new RetryPolicy(9, null, null, null, null, "ask_somebody");
                static final RetryPolicy LOST = new RetryPolicy(9, null, null, null, null, "lost");
                static void main() {
                    client.installPolicy("agent", FlowPolicyOptions.builder().POLICY.build());
                    flows.workflow("agent", "think")
                        .state("think", ctx -> Outcomes.transition("ship"))
                        .state("ship", ctx -> Outcomes.complete(null))
                        .state("lost", ctx -> Outcomes.complete(null));
                }
                """;
        // "ask_somebody" has no handler, as the guide about retries advises.
        code(code.replace(
                        "POLICY",
                        "retry(PATIENT).statePolicy(\"ship\", FlowStatePolicy.parallel(LOST))"))
                .finds()
                .goes("think", "ship | ask_somebody")
                .goes("ship", "lost | completed")
                .goes("lost", "ask_somebody | completed");
        code(code.replace(
                        "POLICY",
                        "statePolicies(Map.of(\"think\", new FlowStatePolicy(null, PATIENT),"
                                + " \"ship\", FlowStatePolicy.fifo(LOST)))"))
                .finds()
                .goes("think", "ship | ask_somebody")
                .goes("lost", "completed");
        code(code.replace("POLICY", "state(\"ship\").retry(LOST)"))
                .finds()
                .goes("think", "ship")
                .goes("ship", "lost | completed");
    }

    @Test
    void aHelperMayChooseTheNextState() {
        code(agent(
                                "Outcome choice = bySize(ctx); return choice;",
                                state("large", DONE),
                                state("small", DONE),
                                state("medium", DONE))
                        + """
                                static Outcome bySize(WorkflowContext ctx) {
                                    if (ctx.payload() != null) return Outcomes.transition("large");
                                    return Outcomes.transition("small");
                                }
                                """)
                .finds("FLOW004 warning medium")
                .goes("think", "large | small");
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "return TABLE.get(ctx.id());                                          | ship, completed",
                "return TABLE.getOrDefault(ctx.id(), Outcomes.fail(1));               | ship, completed, failed",
                "return audit(ctx, Outcomes.transition(\"ship\"));                    | ship",
                "return List.<Outcome>of(Outcomes.transition(\"ship\")).get(0);       | ship",
                "Decision d = new Decision(Outcomes.transition(\"ship\")); return d.outcome();  | ship",
                "Outcome[] made = {Outcomes.transition(\"ship\")}; return made[0];    | ship",
                "return find(ctx).orElse(Outcomes.complete(null));                    | ship, completed",
                "return find(ctx).orElseGet(() -> Outcomes.complete(null));           | ship, completed",
                "return Optional.of(1).map(Outcomes::complete).get();                 | completed",
                "Outcome next = Outcomes.fail(1); if (ctx.payload() == null) next = Outcomes.transition(\"ship\");"
                        + " return next;                                              | ship, failed"
            })
    void anOutcomeMayTakeAWayAround(String body, String ways) {
        code(
                        """
                        static final Map<String, Outcome> TABLE =
                            Map.of("yes", Outcomes.transition("ship"), "no", Outcomes.complete(null));
                        record Decision(Outcome outcome) {}
                        static Outcome audit(WorkflowContext ctx, Outcome outcome) {
                            System.out.println(ctx.id());
                            return outcome;
                        }
                        static Optional<Outcome> find(WorkflowContext ctx) {
                            return ctx.payload() == null ? Optional.empty() : Optional.of(Outcomes.transition("ship"));
                        }
                        """
                                + agent(body, state("ship", DONE)),
                        "ship")
                .goes("think", ways.replace(", ", " | "))
                .notChecked(0);
    }

    @Test
    void aHelperThatCannotBeReadSilencesTheRule() {
        Checked result =
                code(agent("return elsewhere.Library.choose(ctx);", state("large", DONE)))
                        .finds()
                        .notChecked(1);
        contains(result.report().unread().get(0).what(), "what this returns");
        contains(result.report().asText(), "think -> ?  (not all of it can be read)");
    }

    @ParameterizedTest
    @ValueSource(strings = {"completed", "failed", "cancelled", "running"})
    void aHandlerForAStateOfTheServerNeverRuns(String name) {
        Diagnostic one = code(agent(DONE, state(name, DONE))).only("FLOW004 warning " + name);
        contains(one.said().message(), "never runs");
    }

    // FLOW005: a target that cannot be read

    @Test
    void aTargetThatIsComputed() {
        Checked result =
                code(agent(
                                "return Outcomes.transition((String) ctx.payload());",
                                state("ship", DONE)))
                        .finds("FLOW005 warning think")
                        .notChecked(1);
        contains(result.report().unread().get(0).what(), "the name of the next state");
    }

    @ParameterizedTest
    @ValueSource(strings = {"NEXT.get(ctx.id())", "NEXT.get(\"paid\")", "choose(ctx)", "ORDER[1]"})
    void aTargetFromAFewNamesCanBeRead(String target) {
        String code =
                """
                static final Map<String, String> NEXT = Map.of("paid", "ship", "new", "ship");
                static final String[] ORDER = {"ship", "ship"};
                static String choose(WorkflowContext ctx) {
                    if (ctx.payload() != null) return "ship";
                    return NEXT.get("new");
                }
                """
                        + agent("return Outcomes.transition(" + target + ");", state("ship", DONE));
        code(code).finds().goes("think", "ship");
        // Nobody knows which of them counts.
        Checked other = code(code.replace("\"new\", \"ship\"", "\"new\", \"bill\""));
        assertEquals(0, other.report().count(Severity.ERROR), other.report()::asText);
    }

    @Test
    void aTableThatCannotBeRead() {
        code("static Map<String, String> next = new Properties() == null ? null : read();"
                        + "static Map<String, String> read() { return Map.copyOf(System.getenv()); }"
                        + agent("return Outcomes.transition(next.get(ctx.id()));"))
                .finds("FLOW005 warning think");
    }

    @Test
    void aVariableWithSeveralValues() {
        code(agent(
                        "String target = \"ship\"; if (ctx.payload() == null) target = \"lost\";"
                                + " return Outcomes.transition(target);",
                        state("ship", DONE)))
                .finds("FLOW001 warning think")
                .goes("think", "ship | lost");
    }

    @Test
    void aReturnInFinallyCountsAndNotTheOneBeforeIt() {
        String body =
                "try { return Outcomes.transition(\"nowhere\"); } finally { " + to("ship") + " }";
        code(agent(body, state("ship", DONE))).finds().goes("think", "ship");
    }

    @Test
    void whatALambdaKeepsIsNotLost() {
        String line =
                "Outcome[] out = new Outcome[1]; Runnable work = () -> out[0] ="
                        + " Outcomes.transition(\"ship\"); work.run(); return out[0];";
        code(agent(line, state("ship", DONE))).finds().goes("think", "?").notChecked(1);
        code(agent(line.replace("out[0] = ", ""), state("ship", DONE)))
                .finds("FLOW006 warning think");
    }

    // FLOW006: an outcome that is not returned

    @Test
    void aForgottenReturn() {
        // Again one message: that "ship" is never reached follows from it.
        Checked result =
                code(agent("Outcomes.transition(\"ship\");\n" + DONE, state("ship", DONE)));
        Diagnostic one = result.only("FLOW006 error think");
        result.isAt(one, "transition(\"ship\"");
        contains(one.said().fix(), "return Outcomes.transition(\"ship\")");
        lacks(one.said().fix(), "CompletableFuture");
    }

    @Test
    void aForgottenReturnInAnAsynchronousHandler() {
        Diagnostic one =
                code("""
                                static void main() {
                                    flows.workflow("agent", "think").stateAsync("think", ctx -> {
                                        Outcomes.complete(1);
                                        return CompletableFuture.completedFuture(Outcomes.complete(null));
                                    });
                                }
                                """)
                        .only("FLOW006 error think");
        contains(
                one.said().fix(), "return CompletableFuture.completedFuture(Outcomes.complete(1))");
    }

    @Test
    void aHelperWhoseAnswerIsLeftOutMayBeMeant() {
        Diagnostic one =
                code(agent("tell(ctx);\n" + to("ship"), state("ship", DONE))
                                + "static Outcome tell(WorkflowContext ctx) {"
                                + " System.out.println(ctx.id()); return Outcomes.transition(\"ship\"); }")
                        .only("FLOW006 warning think");
        contains(one.said().fix(), "return tell(ctx), if that is the answer");
    }

    @Test
    void aHelperThatReturnsNothingOfInterestMayBeCalled() {
        code(agent(
                                """
                                        note(ctx);
                                        client.transition(TransitionOptions.builder("b", "x", "ship", "t", 1).build());
                                        Outcome outcome = Outcomes.complete(null);
                                        return outcome;
                                        """)
                        + "static boolean note(WorkflowContext ctx) { System.out.println(ctx.id()); return true; }")
                .finds();
    }

    // FLOW007: nothing is returned

    @Test
    void nullIsAnError() {
        Checked result = code(agent("if (ctx.payload() == null) {\nreturn null;\n}\n" + DONE));
        Diagnostic one = result.only("FLOW007 error think");
        result.goes("think", "completed | failed"); // The worker fails it.
        result.isAt(one, "return null;");
        contains(one.said().why(), "for good");
        contains(one.said().fix(), "return Outcomes.complete(null)");
    }

    @Test
    void anAsynchronousHandlerMayGiveNothingInTwoWays() {
        String code =
                "static void main() { flows.workflow(\"agent\", \"think\").stateAsync(\"think\", ctx -> {"
                        + " if (ctx.payload() == null) return NOTHING;"
                        + " return CompletableFuture.completedFuture(Outcomes.complete(null)); }); }";
        Checked noStage = code(code.replace("NOTHING", "null"));
        contains(noStage.only("FLOW007 error think").said().why(), "tries again");
        noStage.goes("think", "completed | retry");
        Checked empty =
                code(code.replace("NOTHING", "CompletableFuture.completedFuture((Outcome) null)"));
        contains(empty.only("FLOW007 error think").said().why(), "for good");
        empty.goes("think", "completed | failed");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "Outcome next = null; if (ctx.payload() != null) next = Outcomes.complete(null); return next;",
                "return maybe(ctx);",
                "return ctx.payload() == null ? null : Outcomes.complete(1);"
            })
    void anOutcomeThatMayBeNull(String body) {
        List<String> found =
                code(agent(body)
                                + "static Outcome maybe(WorkflowContext ctx) {"
                                + " return ctx.payload() == null ? null : Outcomes.complete(1); }")
                        .found();
        assertEquals(1, found.size());
        contains(found.get(0), "FLOW007");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "Outcome next = null; if (ctx.payload() != null) { next = Outcomes.complete(null); }"
                        + " else { next = Outcomes.fail(\"no\"); } return next;",
                "Outcome next = maybe(ctx); if (next != null) return next; " + DONE,
                "Outcome next = maybe(ctx); if (next == null) { next = Outcomes.fail(1); } return next;",
                "Outcome next = maybe(ctx); if (null == next || ctx.payload() == null) throw new Error();"
                        + " return next;",
                "Outcome next = maybe(ctx); return next != null ? next : Outcomes.fail(1);",
                "Outcome next = maybe(ctx); if (!(next == null)) { return next; } " + DONE
            })
    void nullThatNobodyReturns(String body) {
        code(agent(body)
                        + "static Outcome maybe(WorkflowContext ctx) {"
                        + " if (ctx.payload() != null) return null; return Outcomes.complete(1); }")
                .finds();
    }

    // Steps

    @Test
    void stepsAreFollowed() {
        code(agent(
                        "ctx.step(\"flight\", () -> 1, \"hotel\"); " + to("confirm"),
                        state(
                                "hotel",
                                "Integer room = ctx.step(\"hotel\", () -> 1, \"confirm\", Integer.class); "
                                        + DONE),
                        state("confirm", DONE)))
                .finds()
                .goes("think", "hotel")
                .goes("hotel", "confirm")
                .goes("confirm", "completed");
    }

    @Test
    void asynchronousStepsAreFollowed() {
        code("""
                        static void main() {
                            flows.workflow("agent", "think")
                                .stateAsync("think", ctx -> ctx
                                    .stepAsync("flight", () -> CompletableFuture.completedFuture(1), "hotel")
                                    .thenCompose(flight -> ctx.advanceAsync("confirm"))
                                    .thenApply(moved -> Outcomes.complete(moved)))
                                .state("hotel", ctx -> Outcomes.transition("confirm"))
                                .state("confirm", ctx -> Outcomes.complete(null));
                        }
                        """)
                .finds()
                .goes("think", "hotel")
                .goes("hotel", "confirm")
                .goes("confirm", "completed")
                .notChecked(0);
    }

    @Test
    void stagesCarryTheOutcome() {
        String code =
                """
                static void main() {
                    flows.workflow("agent", "think")
                        .stateAsync("think", ctx -> BODY)
                        .state("ship", ctx -> Outcomes.complete(null));
                }
                static CompletableFuture<Integer> pay() { return CompletableFuture.supplyAsync(() -> 1); }
                static CompletionStage<Outcome> ship() { return CompletableFuture.completedFuture(Outcomes.transition("ship")); }
                """;
        for (String body :
                List.of(
                        "pay().thenApply(paid -> Outcomes.transition(\"ship\"))",
                        "pay().thenCompose(paid -> ship())",
                        "pay().thenApply(paid -> (Outcome) Outcomes.complete(1)).thenCompose(any -> ship())",
                        "CompletableFuture.supplyAsync(() -> Outcomes.transition(\"ship\"))",
                        "ship()",
                        "ship().whenComplete((outcome, error) -> System.out.println(outcome))",
                        "ship().thenApply(outcome -> outcome)")) {
            code(code.replace("BODY", body)).goes("think", "ship").finds().notChecked(0);
        }
        code(code.replace(
                        "BODY",
                        "pay().<Outcome>thenApply(paid -> Outcomes.transition(\"ship\"))"
                                + ".exceptionally(error -> Outcomes.retry(\"again\"))"))
                .finds()
                .goes("think", "ship | retry");
        code(code.replace(
                        "BODY",
                        "pay().handle((paid, error) -> error == null ? Outcomes.transition(\"ship\")"
                                + " : Outcomes.fail(error.getMessage()))"))
                .finds()
                .goes("think", "ship | failed");
        code(code.replace("BODY", "CompletableFuture.failedFuture(new Error())"))
                .finds("FLOW004 warning ship");
    }

    @Test
    void aStepToAStateWithoutAHandler() {
        Diagnostic one =
                code(agent("ctx.advance(\"booked\");\n" + DONE)).only("FLOW001 error think");
        contains(one.said().why(), "dies");
        // Nothing waits there, so the way for a state that waits would only hide it.
        lacks(one.said().fix(), "flow: external");
        contains(one.said().fix(), "what comes after this line");
    }

    @Test
    void stepsInLoops() {
        code(agent(
                        """
                                places:
                                for (String place : List.of("a", "b")) {
                                    if (ctx.payload() == null) { return Outcomes.transition("d"); }
                                    ctx.advance("b");
                                    switch (place) {
                                        case "home":
                                            break places;
                                        case "here":
                                            continue;
                                        case "far":
                                            System.out.println();
                                        default:
                                            ctx.advance("c");
                                    }
                                }
                                while (true) {
                                    if (ctx.payload() != null) { return Outcomes.complete(null); }
                                }
                                """,
                        state("b", DONE),
                        state("c", DONE),
                        state("d", DONE)))
                .finds()
                .goes("think", "b | d | completed")
                .goes("b", "c | b | d | completed")
                .goes("c", "b | d | completed");
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "for (int i = 0; i < 3; i++) { if (i == 1) ctx.advance(\"b\"); } "
                        + DONE
                        + " | b, completed",
                "int i = 0; while (i++ < 3) { ctx.advance(\"b\"); break; } "
                        + DONE
                        + " | b, completed",
                "do { ctx.advance(\"b\"); } while (ctx.payload() == null); " + DONE + " | b",
                "for (;;) { if (ctx.payload() == null) break; } " + DONE + " | completed",
                "synchronized (ctx) { ctx.advance(\"b\"); } " + DONE + " | b",
                "{ ctx.advance(\"b\"); } " + DONE + " | b",
                "a: { if (ctx.payload() == null) break a; ctx.advance(\"b\"); } "
                        + DONE
                        + " | b, completed"
            })
    void everyLoop(String body, String ways) {
        code(agent(body, state("b", DONE))).goes("think", ways.replace(", ", " | "));
    }

    @Test
    void aMethodOfAnInterfaceThatAClassReplaces() {
        String shop =
                """
                interface Shop {
                    default Outcome pay(WorkflowContext ctx) { return Outcomes.transition("ship"); }
                }
                static class Till implements Shop {
                    @Override
                    public Outcome pay(WorkflowContext ctx) { return Shop.super.pay(ctx); }
                }
                """;
        code(shop + agent("return new Till().pay(ctx);", state("ship", DONE)))
                .finds()
                .goes("think", "ship");
    }

    @Test
    void anObjectThatHandsItsWorkToAnotherIsNoLoop() {
        // The class of the other one is not in the project, so the only one there is it itself.
        String shop =
                """
                interface Shop {
                    Outcome pay(WorkflowContext ctx);
                    int total(WorkflowContext ctx);
                }
                record Logged(Shop shop) implements Shop {
                    @Override
                    public Outcome pay(WorkflowContext ctx) { return shop.pay(ctx); }
                    @Override
                    public int total(WorkflowContext ctx) { return shop.total(ctx); }
                }
                static Shop shop = ServiceLoader.load(Shop.class).findFirst().orElseThrow();
                """;
        code(shop + agent("return shop.pay(ctx);")).finds().notChecked(1);
        code(shop + agent("int total = shop.total(ctx);" + DONE))
                .finds()
                .goes("think", "completed")
                .notChecked(0);
    }

    @Test
    void methodsThatCallEachOtherLeaveNothingUnread() {
        String methods =
                """
                static Outcome first(WorkflowContext ctx) {
                    if (ctx.payload() == null) return Outcomes.complete(null);
                    return second(ctx);
                }
                static Outcome second(WorkflowContext ctx) { return first(ctx); }
                static Outcome longer(WorkflowContext ctx, String text) {
                    if (ctx.payload() == null) return Outcomes.complete(text);
                    return longer(ctx, text + "x");
                }
                """;
        code(methods + agent("return first(ctx);")).goes("think", "completed").notChecked(0);
        code(methods + agent("return longer(ctx, \"a\");"))
                .goes("think", "completed")
                .notChecked(0);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "while (stop()) System.gc();",
                "for (; stop(); ) System.gc();",
                "if (stop()) System.gc(); else System.gc();",
                "do System.gc(); while (stop());",
                "for (int i = 0; stop(); i++) System.gc();"
            })
    void aConditionThatOnlyThrows(String line) {
        String stop = "static boolean stop() { throw new IllegalStateException(\"no\"); }\n";
        code(stop + agent(line + DONE)).finds().goes("think", "");
    }

    @Test
    void aSwitchWithADefaultLeavesNothingOver() {
        String code =
                agent(
                        """
                        switch ((String) ctx.payload()) {
                            case "paid":
                                return Outcomes.transition("ship");
                            CASE
                                return Outcomes.fail("declined");
                        }
                        REST
                        """,
                        state("ship", DONE));
        code(code.replace("CASE", "default:").replace("REST", ""))
                .finds()
                .goes("think", "ship | failed");
        code(code.replace("CASE", "case \"late\":").replace("REST", DONE))
                .finds()
                .goes("think", "ship | completed | failed");
        code(agent(
                        "switch ((String) ctx.payload()) { case \"paid\" -> ctx.advance(\"ship\");"
                                + " case \"late\" -> { return Outcomes.fail(1); }"
                                + " default -> System.out.println(); } "
                                + DONE,
                        state("ship", DONE)))
                .finds()
                .goes("think", "ship | completed | failed")
                .goes("ship", "completed");
        code(agent(
                        "return switch ((String) ctx.payload()) { case \"paid\" -> Outcomes.transition(\"ship\");"
                                + " case \"late\": System.out.println(); default: yield Outcomes.fail(1); };"
                                        .replace(
                                                "case \"late\": System.out.println(); default: yield",
                                                "default ->"),
                        state("ship", DONE)))
                .finds()
                .goes("think", "ship | failed");
    }

    // Errors

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                // A step that moved the Flow may be followed by an error.
                "try { ctx.advance(\"b\"); pay(); } catch (RuntimeException e) { return Outcomes.transition(\"c\"); } "
                        + DONE
                        + " | b, c | c, completed",
                "try { return Outcomes.transition(\"b\"); } catch (RuntimeException e) { return Outcomes.fail(1); }"
                        + " finally { pay(); } | b, failed | completed",
                "try { pay(); } finally { ctx.advance(\"b\"); } " + DONE + " | b | completed",
                "try (Stream<String> all = Stream.of()) { ctx.advance(\"b\"); } "
                        + DONE
                        + " | b | completed",
                "Outcome next = Outcomes.fail(1); try { next = Outcomes.transition(\"b\"); pay(); }"
                        + " catch (RuntimeException e) { pay(); } return next; | b, failed | completed"
            })
    void whatMayBeThrownIsCaught(String body, String think, String next) {
        code("import java.util.stream.Stream;\n"
                        + agent(body, state("b", DONE), state("c", DONE))
                        + "static void pay() {}")
                .goes("think", think.replace(", ", " | "))
                .goes("b", next.replace(", ", " | "));
    }

    // Methods, lambdas and interfaces

    @Test
    void lambdasInAHandlerUseItsFlow() {
        code(agent(
                                """
                                        Runnable book = () -> ctx.advance("ship");
                                        book.run();
                                        List.of(1).forEach(each -> System.out.println(ctx.id()));
                                        again(3);
                                        return ship(ctx);
                                        """,
                                "agent.state(\"ship\", App::ship);")
                        + "static int again(int n) { return n == 0 ? 0 : again(n - 1); }"
                        + "static Outcome ship(WorkflowContext ctx) { return Outcomes.complete(null); }")
                .finds()
                .goes("think", "ship")
                .goes("ship", "completed");
    }

    @Test
    void methodsAndInterfacesAreFollowed() {
        code("""
                        interface Planner { Outcome plan(WorkflowContext ctx); }
                        static class Fast implements Planner {
                            public Outcome plan(WorkflowContext ctx) { return Outcomes.transition("act"); }
                        }
                        static class Agent {
                            private final Planner planner;
                            Agent(Planner planner) { this.planner = planner; }
                            Outcome think(WorkflowContext ctx) { return planner.plan(ctx); }
                            Outcome act(WorkflowContext ctx) { return Outcomes.complete(null); }
                        }
                        static void main() {
                            Agent a = new Agent(new Fast());
                            flows.workflow("agent", "think").state("think", a::think).state("act", a::act);
                        }
                        """)
                .finds()
                .goes("think", "act")
                .goes("act", "completed")
                .notChecked(0);
    }

    @Test
    void onlyOneClassMayStandBehindAnInterface() {
        String code =
                """
                interface Planner { Outcome plan(WorkflowContext ctx); }
                static class Fast implements Planner {
                    public Outcome plan(WorkflowContext ctx) { return Outcomes.transition("act"); }
                }
                record Agent(Planner planner) {
                    void register(Workflow agent) {
                        agent.state("think", ctx -> planner.plan(ctx)).state("act", ctx -> Outcomes.complete(null));
                    }
                }
                static void start(Agent injected) { injected.register(flows.workflow("agent", "think")); }
                """;
        code(code).finds().goes("think", "act").notChecked(0);
        code(code
                        + "static class Slow implements Planner {"
                        + " public Outcome plan(WorkflowContext ctx) { return Outcomes.complete(null); } }")
                .finds()
                .goes("think", "?")
                .notChecked(1);
    }

    @Test
    void methodsThatAreToldWhereToGo() {
        code(agent(
                                "return move(ctx, \"act\", \"stop\");",
                                state("act", "return move(ctx, \"think\", \"stopp\");"),
                                state("stop", DONE))
                        + """
                                static Outcome move(WorkflowContext ctx, String to, String otherwise) {
                                    if (ctx.payload() == null) return leave(otherwise);
                                    return leave(to);
                                }
                                static Outcome leave(String state) { return Outcomes.transition(state); }
                                """)
                // What one call gives counts for that call only.
                .finds("FLOW001 error act")
                .goes("think", "stop | act")
                .goes("act", "stopp | think");
    }

    @Test
    void methodsThatGiveEachOtherAStateAreFollowed() {
        code(agent("return first(ctx, \"ship\");", state("ship", DONE))
                        + """
                                static Outcome first(WorkflowContext ctx, String state) {
                                    if (ctx.payload() == null) return second(ctx, "help");
                                    return second(ctx, state);
                                }
                                static Outcome second(WorkflowContext ctx, String state) {
                                    if (ctx.payload().equals(1)) return first(ctx, state);
                                    return Outcomes.transition(state);
                                }
                                """)
                .finds("FLOW001 error think")
                .goes("think", "help | ship");
    }

    @Test
    void theContextInTheHandsOfOthers() {
        // Code that cannot be read may move the Flow, so nobody can say what follows.
        code(agent("elsewhere.Library.choose(ctx);\n" + AGAIN, state("ship", DONE))).finds();
    }
}
