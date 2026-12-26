package com.ferricstore.check;

import com.ferricstore.check.Reading.CallMade;
import com.sun.source.tree.Tree;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * FLOW101, FLOW102 and FLOW103. A worker can die after it charged a card and before the Flow moved
 * on, and the handler then runs again. This finds what a second run would do twice. All of it is
 * advice, because the code does not show what the other system does with a second call.
 */
final class Repeats {
    private final Program program;
    private final Guards guards;
    private final Keys keys;
    private final Services services;

    Repeats(Project project, Guards guards) {
        this.guards = guards;
        program = project.program();
        keys = new Keys(project);
        services = new Services(project);
    }

    /**
     * What may happen twice at one place.
     *
     * @param at the place that it is told at
     * @param call the call that does it
     * @param service what is called, for FLOW101
     * @param change the part of the key that changes, for FLOW102
     * @param statement what the SQL does, for FLOW103
     */
    record Problem(
            String code, Tree at, Tree call, Service service, Tree change, Statement statement) {}

    /** A problem with every state in which the handlers come there. */
    static final class Repeated {
        private final Problem problem;
        private final String context;
        private final Set<String> states = new HashSet<>();
        private boolean isInLoop;

        Repeated(Problem problem, String context) {
            this.problem = problem;
            this.context = context;
        }

        void add(Set<String> more, boolean isMany) {
            states.addAll(more);
            isInLoop = isInLoop || isMany;
        }

        Problem problem() {
            return problem;
        }

        /** What the {@code WorkflowContext} is called there, or {@code null}. */
        String context() {
            return context;
        }

        Set<String> states() {
            return states;
        }

        boolean isInLoop() {
            return isInLoop;
        }
    }

    /** Tells of each such place once, however many states come there. */
    void apply(Graph graph, Results results) {
        Map<List<Object>, Repeated> found = new LinkedHashMap<>();
        Map<Tree, Tree> told = new HashMap<>();
        for (CallMade each : graph.own().calls()) {
            Way way = guards.way(each.call(), each.root(), each.way());
            problems(each, way, told)
                    .forEach(
                            one ->
                                    found.computeIfAbsent(
                                                    List.of(one.code(), one.at()),
                                                    key -> new Repeated(one, each.context()))
                                            .add(each.states(), way.isInLoop()));
        }
        List<Repeated> all =
                found.values().stream().filter(each -> !each.states.isEmpty()).toList();
        Advice advice = new Advice(graph, all);
        for (Repeated each : all) {
            results.add(
                    each.problem.code(),
                    Severity.RECOMMENDATION,
                    program.place(each.problem.at()),
                    graph.flow().name(),
                    advice.states(each).get(0),
                    advice.about(each));
        }
    }

    private List<Problem> problems(CallMade made, Way way, Map<Tree, Tree> told) {
        List<Problem> found = new ArrayList<>();
        if (way.isOnce()) {
            return found;
        }
        Tree call = made.call();
        Keys.Change change = keys.whatChanges(call, made.scope());
        // What a caller made is told where it is made for the first time.
        if (change != null
                && change.at().equals(told.computeIfAbsent(change.part(), key -> change.at()))) {
            found.add(new Problem("FLOW102", change.at(), call, null, change.part(), null));
        }
        if (way.hasNote()) {
            return found;
        }
        Service service = services.of(call, made.scope());
        if (service != null && (service.takes() == null || !keys.mayBeGiven(call, made.scope()))) {
            found.add(new Problem("FLOW101", call, call, service, null, null));
        }
        for (Statement each : guards.databases().statementsOf(call, made.scope())) {
            boolean addsARow = "insert".equals(each.verb()) && !each.keepsOneRow();
            if ((each.change() != null || addsARow)
                    && !guards.isOnce(call, made.root(), addsARow ? each.table() : null)) {
                found.add(new Problem("FLOW103", call, call, null, null, each));
                break;
            }
        }
        return found;
    }
}
