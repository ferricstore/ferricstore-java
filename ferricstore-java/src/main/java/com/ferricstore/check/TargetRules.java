package com.ferricstore.check;

import com.ferricstore.check.Flows.Begin;
import com.ferricstore.check.Reading.By;
import com.ferricstore.check.Reading.Edge;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** FLOW001 and FLOW002: every state that a Flow comes to, or starts in, has a handler. */
final class TargetRules {
    /** How much two names are alike when one of them is a mistake in writing the other. */
    private static final double IS_ALIKE = 0.8;

    private final Graph graph;
    private final Results results;

    TargetRules(Graph graph, Results results) {
        this.graph = graph;
        this.results = results;
    }

    /** Applies them, and says whether the first state has no handler. */
    boolean apply() {
        missingHandlers();
        firstStateOfChildren();
        return firstState();
    }

    private void add(String code, boolean isSure, Place place, String state, Said said) {
        results.add(code, Severity.of(isSure), place, graph.flow().name(), state, said);
    }

    private static boolean needsATarget(Edge each) {
        boolean isEndOfParent =
                each.by() == By.CHILDREN && Sdk.END_STATES.containsKey(each.target());
        return each.by() != By.WAIT && each.by() != By.RETRIES && !isEndOfParent;
    }

    private void missingHandlers() {
        Map<String, List<Edge>> byTarget =
                ownEdges().stream()
                        .filter(TargetRules::needsATarget)
                        .collect(
                                Collectors.groupingBy(
                                        Edge::target, LinkedHashMap::new, Collectors.toList()));
        Comparator<Edge> byPlace = Comparator.comparing(Edge::place, Place.IN_ORDER);
        byTarget.forEach(
                (target, edges) -> {
                    if (Sdk.RESERVED.containsKey(target)) {
                        Comparator<Edge> bySure = Comparator.comparing(each -> !each.isSure());
                        edges.stream()
                                .min(bySure.thenComparing(byPlace))
                                .ifPresent(first -> refused(target, first));
                    } else if (graph.needsHandler(target)) {
                        edges.stream()
                                .min(byPlace)
                                .ifPresent(first -> missing(target, first, edges));
                    }
                });
    }

    /**
     * The ways that this workflow opens itself, and those of signals that may be for it: a signal
     * can be for another workflow with a state of the same name.
     */
    private List<Edge> ownEdges() {
        Set<String> left = new HashSet<>(graph.flow().handlers().keySet());
        graph.own().edges().forEach(each -> left.add(each.target()));
        List<Edge> found = new ArrayList<>(graph.own().edges());
        for (Edge each : graph.edges()) {
            if (each.by() == By.SIGNAL && left.contains(each.source())) {
                if (Sdk.RESERVED.containsKey(each.target())) {
                    found.add(each); // The server refuses its own states for every workflow.
                } else if (graph.flows().workflows().stream()
                        .noneMatch(flow -> flow.handlers().containsKey(each.target()))) {
                    found.add(doubtful(each));
                }
            }
        }
        return found;
    }

    private static Edge doubtful(Edge edge) {
        return new Edge(edge.source(), edge.target(), edge.by(), edge.place(), false, edge.waits());
    }

    private void refused(String target, Edge edge) {
        String goes = edge.isSure() ? "goes" : "may go";
        add(
                "FLOW001",
                edge.isSure(),
                edge.place(),
                edge.source(),
                new Said(
                        "\""
                                + edge.source()
                                + "\" "
                                + goes
                                + " to \""
                                + target
                                + "\", which the server refuses",
                        "only the server puts a Flow in this state, so the Flow is not moved",
                        "write " + Sdk.RESERVED.get(target)));
    }

    private void missing(String target, Edge edge, List<Edge> edges) {
        boolean isSure =
                graph.isAllRead(target, edges.stream().map(Edge::place).toList())
                        && edges.stream().anyMatch(Edge::isSure);
        String why = "no worker takes a Flow in this state, so it stays there";
        String fix = advice(target);
        if (edge.by() == By.STEP) {
            why = "if the worker dies after this line, no other worker goes on with the Flow";
            fix = "add a handler for it that does what comes after this line";
        } else if (edges.stream().allMatch(Edge::waits)) {
            why = "no worker takes a Flow in this state, also not when the time has come";
            fix =
                    meant(target)
                            + "add a handler for it. It runs when the time has come, unless a signal"
                            + " moves the Flow before";
        }
        if (!isSure) {
            why += "; not all of the code can be read, so this may be right";
        }
        add(
                "FLOW001",
                isSure,
                edge.place(),
                edge.source(),
                new Said(
                        "\""
                                + edge.source()
                                + "\" goes to \""
                                + target
                                + "\", which has no handler"
                                + otherLines(edge, edges),
                        why,
                        fix));
    }

    private static String otherLines(Edge first, List<Edge> edges) {
        String others =
                edges.stream()
                        .map(Edge::place)
                        .filter(each -> each.file().equals(first.place().file()))
                        .map(Place::line)
                        .filter(each -> each != first.place().line())
                        .distinct()
                        .sorted()
                        .map(String::valueOf)
                        .collect(Collectors.joining(", "));
        return others.isEmpty() ? "" : " (also on line " + others + ")";
    }

    /** The state with a handler that has nearly the same name. */
    private String meant(String state) {
        return graph.handled().stream()
                .filter(each -> Likeness.of(state, each) >= IS_ALIKE)
                .sorted()
                .max(Comparator.comparingDouble(each -> Likeness.of(state, each)))
                .map(each -> "write \"" + each + "\" if that is what you mean, or ")
                .orElse("");
    }

    private String advice(String state) {
        return meant(state)
                + "add a handler for it. If the Flow waits there on purpose, for a signal or another"
                + " program, add no handler, which would end the wait: mark the line with // flow:"
                + " external";
    }

    private boolean firstState() {
        if (graph.handled().isEmpty()) {
            return false;
        }
        boolean isMissing = false;
        boolean isTold = false;
        for (Workflow each :
                Stream.concat(graph.family().stream(), graph.starters().stream()).toList()) {
            String first = graph.missingFirst(each);
            if (first == null) {
                continue;
            }
            isTold = isTold || Sdk.FIRST_STATE.equals(first) && !each.handlers().isEmpty();
            if (each.equals(graph.flow()) || graph.starters().contains(each)) {
                isMissing = true;
                wrongFirst(each, first);
            }
        }
        for (Begin each : graph.begins()) {
            String state =
                    each.states().texts().stream()
                            .filter(graph::needsHandler)
                            .findFirst()
                            .orElse(null);
            // The workflow itself was told about "queued" before.
            if (state != null && (each.isNamed() || !isTold)) {
                isMissing = true;
                wrongBegin(each, state);
            }
        }
        return isMissing;
    }

    private void wrongFirst(Workflow flow, String first) {
        boolean isGiven = Graph.isFirstGiven(flow);
        add(
                "FLOW002",
                flow.first().sure() && graph.isAllRead(first, List.of(flow.place())),
                flow.place(),
                first,
                new Said(
                        isGiven
                                ? "Flows start in \"" + first + "\", which has no handler"
                                : "no first state is given, so Flows start in \""
                                        + first
                                        + "\", with no handler",
                        "no worker takes a new Flow, so nothing happens",
                        isGiven
                                ? advice(first)
                                : "give workflow() the first state, such as \""
                                        + graph.firstHandler()
                                        + "\""));
    }

    private void wrongBegin(Begin begin, String state) {
        add(
                "FLOW002",
                begin.states().sure() && graph.isAllRead(state, List.of(begin.place())),
                begin.place(),
                state,
                new Said(
                        "this starts a Flow of type \""
                                + begin.type()
                                + "\" in \""
                                + state
                                + "\", which has no handler",
                        "no worker takes it, so nothing happens",
                        begin.isNamed()
                                ? advice(state)
                                : "name the state, "
                                        + begin.naming().replace("STATE", graph.begin())
                                        + ", or use start() of the workflow, which knows the first"
                                        + " one"));
    }

    /** A {@code ChildSpec} cannot name a state. */
    private void firstStateOfChildren() {
        Workflow flow = graph.flow();
        boolean isStarted = flow.first() != null && flow.first().texts().contains(Sdk.FIRST_STATE);
        if (flow.type() == null
                || !graph.flows().childTypes().contains(flow.type())
                || flow.handlers().isEmpty()
                || !flow.isMadeHere()
                || isStarted
                || !graph.needsHandler(Sdk.FIRST_STATE)) {
            return;
        }
        String begin = flow.first() == null ? flow.order().get(0) : flow.first().first();
        add(
                "FLOW002",
                graph.isAllRead(Sdk.FIRST_STATE, List.of()),
                flow.place(),
                Sdk.FIRST_STATE,
                new Said(
                        "children of type \""
                                + flow.type()
                                + "\" start in \""
                                + Sdk.FIRST_STATE
                                + "\", which has no handler",
                        "a ChildSpec cannot name a state, and the first state of a workflow counts"
                                + " only for start(). No worker takes the child, and its parent waits"
                                + " for ever",
                        "call the state \""
                                + begin
                                + "\" of this workflow \""
                                + Sdk.FIRST_STATE
                                + "\""));
    }
}
