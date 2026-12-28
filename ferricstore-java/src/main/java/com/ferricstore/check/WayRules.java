package com.ferricstore.check;

import com.ferricstore.check.Flows.Mention;
import com.ferricstore.check.Flows.Signal;
import com.ferricstore.check.Reading.By;
import com.ferricstore.check.Reading.Edge;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** FLOW003 and FLOW004: every way comes to an end, and a Flow comes to every state. */
final class WayRules {
    private final Graph graph;
    private final Results results;
    private final Workflow flow;
    private final boolean isFirstMissing;

    /**
     * @param isFirstMissing whether the first state has no handler: then every other state would be
     *     without a way to it
     */
    WayRules(Graph graph, Results results, boolean isFirstMissing) {
        this.graph = graph;
        this.results = results;
        this.isFirstMissing = isFirstMissing;
        flow = graph.flow();
    }

    void apply() {
        handlersOfTheServer();
        endlessLoops();
        unreachedStates();
    }

    private void add(String code, Severity severity, String state, Said said) {
        Place place = flow.handlers().get(state).place();
        results.add(code, severity, place, flow.name(), state, said);
    }

    // FLOW003

    private void endlessLoops() {
        Set<String> told = new HashSet<>();
        List<String> stuck =
                flow.handlers().keySet().stream()
                        .filter(
                                state ->
                                        graph.reach(state).stream()
                                                .noneMatch(each -> graph.known(each).mayEnd()))
                        .toList();
        for (String state : graph.byLine(stuck)) {
            Set<String> loop = graph.reach(state);
            // Only the loop itself is told, not the states that lead to it.
            boolean leadsHere = loop.stream().allMatch(each -> graph.reach(each).contains(state));
            if (leadsHere && !told.contains(state)) {
                told.addAll(loop);
                endlessLoop(state, loop);
            }
        }
    }

    private void endlessLoop(String state, Set<String> loop) {
        boolean waits =
                graph.edges().stream()
                        .anyMatch(each -> each.waits() && loop.contains(each.source()));
        boolean isDoubted =
                graph.flows().signals().stream().anyMatch(each -> each.leaves() == null);
        String others =
                graph.byLine(loop).stream()
                        .filter(each -> !each.equals(state))
                        .map(each -> "\"" + each + "\"")
                        .collect(Collectors.joining(", "));
        String why = "nothing in these states completes or fails the Flow";
        String fix = "return Outcomes.complete(...) or Outcomes.fail(...) when the work is done";
        if (waits) {
            why += ", so it ends only when something outside ends it";
            fix += ". If it is meant to go on until it is cancelled, add // flow: ignore FLOW003";
        }
        add(
                "FLOW003",
                Severity.of(!waits && !isDoubted),
                state,
                new Said(
                        "\""
                                + state
                                + "\" goes on for ever: it only leads "
                                + (others.isEmpty()
                                        ? "back to itself"
                                        : "to " + others + " and back"),
                        why,
                        fix));
    }

    // FLOW004

    private void warn(String state, String message, String why, String fix) {
        add("FLOW004", Severity.WARNING, state, new Said(message, why, fix));
    }

    private void handlersOfTheServer() {
        flow.order().stream()
                .filter(Sdk.RESERVED::containsKey)
                .forEach(
                        state ->
                                warn(
                                        state,
                                        "the handler of \"" + state + "\" never runs",
                                        "only the server puts a Flow in this state, and no worker"
                                                + " takes it from there",
                                        "give the state another name, and end the Flow there with"
                                                + " Outcomes.complete(...) or Outcomes.fail(...)"));
    }

    private void unreachedStates() {
        // A forgotten return is told by itself, not once more for each state after it.
        List<Edge> meant = new ArrayList<>();
        for (Reading.Dropped each : graph.own().dropped()) {
            Names targets = each.decision().targets();
            if (targets != null) {
                String from = each.at().state();
                for (String target : targets.texts()) {
                    meant.add(edge(from, target, each.at().place()));
                }
            }
        }
        Set<String> found = unreached(meant);
        Set<String> waiting = found == null ? new HashSet<>() : found;
        waiting.removeAll(Sdk.RESERVED.keySet());
        while (!waiting.isEmpty()) {
            List<String> order = graph.byLine(waiting);
            String state =
                    order.stream()
                            .filter(each -> !isEnteredFrom(waiting, each))
                            .findFirst()
                            .orElse(order.get(0));
            waiting.removeAll(graph.reach(state));
            warn(
                    state,
                    "no Flow comes to \"" + state + "\"",
                    "nothing leads there from \"" + graph.begin() + "\"",
                    "go to it from another state, or remove it when no Flow is in it any more");
        }
    }

    private static Edge edge(String source, String target, Place place) {
        return new Edge(source, target, By.TRANSITION, place, true, false);
    }

    private boolean isEnteredFrom(Set<String> states, String target) {
        return graph.edges().stream()
                .anyMatch(
                        each ->
                                each.target().equals(target)
                                        && states.contains(each.source())
                                        && !each.source().equals(target));
    }

    /**
     * The states with a handler that no Flow comes to. {@code null} when nobody can say.
     *
     * @param more ways that are not there, but that were meant
     */
    Set<String> unreached(List<Edge> more) {
        Set<String> entries = entries();
        if (entries == null) {
            return null;
        }
        Set<String> reached = graph.reach(entries, more);
        if (!reached.stream().allMatch(each -> graph.known(each).isWhole())) {
            return null;
        }
        Set<String> left = new HashSet<>(flow.handlers().keySet());
        left.removeAll(reached);
        return left;
    }

    /**
     * The states a Flow can start in, or be put in. {@code null} when not all of them can be read.
     */
    private Set<String> entries() {
        if (flow.first() == null || !flow.unread().isEmpty() || isFirstMissing) {
            return null;
        }
        Set<String> entries = new HashSet<>();
        for (Workflow each : Stream.concat(Stream.of(flow), graph.starters().stream()).toList()) {
            if (each.first() == null) {
                return null;
            }
            // A worker may leave out where Flows start: another program starts them.
            boolean isUsed = graph.usesFirst(each);
            each.first().texts().stream()
                    .filter(state -> isUsed || !graph.needsHandler(state))
                    .forEach(entries::add);
        }
        Set<String> known = new HashSet<>(entries);
        known.addAll(graph.handled());
        graph.edges().forEach(each -> known.add(each.target()));
        for (Mention each : graph.aboutType(graph.flows().entered())) {
            if (each.states() == null) {
                return null;
            }
            each.states().texts().stream().filter(known::contains).forEach(entries::add);
        }
        for (Signal each : graph.flows().signals()) {
            if (each.enters() == null || each.leaves() == null) {
                return null;
            }
            if (each.leaves().texts().stream().noneMatch(known::contains)) {
                entries.addAll(each.enters().texts());
            }
        }
        return entries;
    }
}
