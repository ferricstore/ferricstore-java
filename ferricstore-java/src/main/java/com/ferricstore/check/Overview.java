package com.ferricstore.check;

import com.ferricstore.check.Reading.By;
import com.ferricstore.check.Reading.Edge;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Set;

/**
 * What a workflow looks like: every state, and what follows it.
 *
 * @param initialState {@code null} when it cannot be read
 * @param isComplete {@code false} when there may be more handlers
 */
record Overview(
        String workflow,
        String file,
        int line,
        String initialState,
        boolean isComplete,
        List<State> states) {

    /** A way on from a state. */
    record Step(String state, String by) {}

    /**
     * One state.
     *
     * @param line {@code null} when it has no handler
     * @param isReached {@code null} when nobody can say that
     */
    record State(
            String state,
            Integer line,
            List<Step> next,
            List<String> ends,
            boolean reads,
            Boolean isReached,
            String note) {}

    /**
     * Describes a workflow.
     *
     * @param unreached the states that no Flow comes to; {@code null} when nobody can say
     */
    static Overview of(Graph graph, Set<String> unreached) {
        Workflow flow = graph.flow();
        String first = flow.first() == null ? null : flow.first().first();
        List<String> order = new ArrayList<>();
        if (first != null && flow.handlers().containsKey(first)) {
            visit(graph, first, order);
        }
        flow.order().forEach(each -> visit(graph, each, order));
        return new Overview(
                flow.name(),
                flow.place().file().label(),
                flow.place().line(),
                first,
                flow.unread().isEmpty(),
                order.stream().map(each -> state(graph, each, unreached)).toList());
    }

    /** Puts the states in the order in which a Flow comes to them. */
    private static void visit(Graph graph, String start, List<String> order) {
        Deque<String> waiting = new ArrayDeque<>(List.of(start));
        while (!waiting.isEmpty()) {
            String state = waiting.pop();
            if (order.contains(state) || Sdk.RESERVED.containsKey(state)) {
                continue;
            }
            order.add(state);
            List<Edge> next = graph.known(state).next();
            for (int place = next.size() - 1; place >= 0; place--) {
                waiting.push(next.get(place).target());
            }
        }
    }

    private static State state(Graph graph, String state, Set<String> unreached) {
        Graph.Known known = graph.known(state);
        Handler handler = graph.flow().handlers().get(state);
        return new State(
                state,
                handler == null ? null : handler.place().line(),
                known.next().stream()
                        .map(each -> new Step(each.target(), each.by().text()))
                        .distinct()
                        .toList(),
                known.ends().stream().map(Decision.Kind::text).toList(),
                Graph.reads(graph.own(), state),
                unreached == null ? null : !unreached.contains(state),
                graph.handled().contains(state) ? "" : whyNoHandler(graph, state, known));
    }

    private static String whyNoHandler(Graph graph, String state, Graph.Known known) {
        if (leavesBy(known, By.CHILDREN)) {
            return "waits for its children";
        }
        if (leavesBy(known, By.SIGNAL)) {
            return "a signal moves it on";
        }
        return graph.isExternal(state) ? "external" : "nothing here moves it on";
    }

    private static boolean leavesBy(Graph.Known known, By way) {
        return known.next().stream().anyMatch(each -> each.by() == way);
    }
}
