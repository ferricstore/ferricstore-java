package com.ferricstore.check;

import com.ferricstore.check.Reading.At;
import com.ferricstore.check.Reading.Dropped;
import com.ferricstore.check.Reading.Empty;
import com.sun.source.tree.Tree;
import javax.lang.model.type.TypeMirror;

/** FLOW005, FLOW006 and FLOW007: what a handler returns can be read, and it is returned. */
final class AnswerRules {
    private final Graph graph;
    private final Results results;
    private final Program program;

    AnswerRules(Graph graph, Results results) {
        this.graph = graph;
        this.results = results;
        program = graph.flows().project().program();
    }

    void apply() {
        graph.own().computed().forEach(this::computedTarget);
        graph.own().dropped().forEach(this::droppedDecision);
        graph.own().empty().forEach(this::emptyReturn);
    }

    private void add(String code, Severity severity, At at, Said said) {
        results.add(code, severity, at.place(), graph.flow().name(), at.state(), said);
    }

    private void computedTarget(At at) {
        add(
                "FLOW005",
                Severity.WARNING,
                at,
                new Said(
                        "where \"" + at.state() + "\" goes cannot be read here",
                        "the name of the next state is computed, so nothing checks that it has a"
                                + " handler",
                        "write the names out, for example with an if for each state"));
    }

    private void droppedDecision(Dropped dropped) {
        Tree node = dropped.at().place().node();
        String code = program.code(node);
        String does = node.equals(dropped.decision().node()) ? "builds " : "calls ";
        String why = "only what a handler returns counts: this line does not move or end the Flow";
        String fix = "return " + asAnswer(node, code, dropped.at().state());
        if (!dropped.isSure()) {
            why += "; it returns something else later, so this may be right";
            fix += ", if that is the answer";
        }
        add(
                "FLOW006",
                Severity.of(dropped.isSure()),
                dropped.at(),
                new Said(
                        "\""
                                + dropped.at().state()
                                + "\" "
                                + does
                                + code
                                + " but does not return it",
                        why,
                        fix));
    }

    /** An asynchronous handler gives a stage and not the outcome itself. */
    private String asAnswer(Tree node, String code, String state) {
        Handler handler = graph.flow().handlers().get(state);
        TypeMirror type = program.type(node);
        boolean isBare = type != null && !Sdk.typeName(Program.classOf(type)).isEmpty();
        return handler != null && handler.isAsync() && isBare
                ? "CompletableFuture.completedFuture(" + code + ")"
                : code;
    }

    private void emptyReturn(Empty empty) {
        String returns = empty.isSure() ? "returns" : "may return";
        String why =
                empty.isStage()
                        ? "a handler of stateAsync has to give a stage: null counts as an error, so the"
                                + " worker tries again, and at last fails the Flow"
                        : "null says nothing about what comes next, so the worker fails the Flow for"
                                + " good";
        String done =
                empty.isStage()
                        ? "CompletableFuture.completedFuture(Outcomes.complete(null))"
                        : "Outcomes.complete(null)";
        add(
                "FLOW007",
                Severity.of(empty.isSure()),
                empty.at(),
                new Said(
                        "\"" + empty.at().state() + "\" " + returns + " null",
                        why,
                        "return "
                                + done
                                + " when the work is done, or throw an exception to try"
                                + " again"));
    }
}
