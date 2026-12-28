package com.ferricstore.check;

import com.ferricstore.check.Flows.Begin;
import com.ferricstore.check.Flows.Mention;
import com.ferricstore.check.Flows.RetryRule;
import com.ferricstore.check.Flows.Signal;
import com.ferricstore.check.Flows.Start;
import com.ferricstore.check.Reading.By;
import com.ferricstore.check.Reading.Edge;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.Tree;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/** The states of one workflow and the ways between them. */
final class Graph {
    private final Flows flows;
    private final Workflow flow;
    private final Reading own;

    /**
     * This workflow and the others with its type: another program, or another value, may handle the
     * other states.
     */
    private final List<Workflow> family = new ArrayList<>();

    /** The workflows of this type without handlers, and the calls that start its Flows. */
    private final List<Workflow> starters;

    private final List<Begin> begins;
    private final List<Reading> readings = new ArrayList<>();
    private final Set<String> handled = new HashSet<>();
    private final Set<String> external = new HashSet<>();
    private final List<Edge> edges;
    private final Map<String, Known> known = new HashMap<>();

    Graph(
            Flows flows,
            Workflow flow,
            Map<Workflow, Reading> readings,
            Collection<String> external) {
        this.flows = flows;
        this.flow = flow;
        own = readings.get(flow);
        family.add(flow);
        flows.workflows().stream()
                .filter(each -> !each.equals(flow) && flow.hasTypeOf(each))
                .forEach(family::add);
        starters = flows.starters().stream().filter(flow::hasTypeOf).toList();
        begins = flows.begins().stream().filter(each -> each.type().equals(flow.type())).toList();
        for (Workflow each : family) {
            this.readings.add(readings.get(each));
            handled.addAll(each.handlers().keySet());
        }
        edges = allEdges();
        this.external.addAll(external);
        for (Edge each : edges) {
            if (Results.isMarkedExternal(each.place())) {
                this.external.add(each.target());
            }
        }
        for (Workflow each : Stream.concat(Stream.of(flow), starters.stream()).toList()) {
            if (each.first() != null && Results.isMarkedExternal(each.place())) {
                this.external.addAll(each.first().texts());
            }
        }
        for (Begin each : begins) {
            if (Results.isMarkedExternal(each.place())) {
                this.external.addAll(each.states().texts());
            }
        }
    }

    /**
     * What is known about one state.
     *
     * @param isWhole {@code false} when the Flow may leave by ways that cannot be read
     */
    record Known(List<Edge> next, List<Decision.Kind> ends, boolean mayEnd, boolean isWhole) {}

    Flows flows() {
        return flows;
    }

    Workflow flow() {
        return flow;
    }

    List<Workflow> family() {
        return family;
    }

    List<Workflow> starters() {
        return starters;
    }

    List<Begin> begins() {
        return begins;
    }

    Reading own() {
        return own;
    }

    List<Edge> edges() {
        return edges;
    }

    /** The states with a handler, also in other workflows of this type. */
    Set<String> handled() {
        return handled;
    }

    boolean isExternal(String state) {
        return external.contains(state);
    }

    private List<Edge> allEdges() {
        List<Edge> found = new ArrayList<>();
        readings.forEach(each -> found.addAll(each.edges()));
        for (Workflow each : family) {
            for (String state : each.order()) {
                String target = afterRetries(state);
                if (target != null) {
                    Place place = each.handlers().get(state).place();
                    found.add(new Edge(state, target, By.RETRIES, place, true, false));
                }
            }
        }
        for (Signal each : flows.signals()) {
            if (each.leaves() != null && each.enters() != null) {
                for (String source : each.leaves().texts()) {
                    for (String target : each.enters().texts()) {
                        boolean isSure = each.enters().sure();
                        found.add(new Edge(source, target, By.SIGNAL, each.place(), isSure, false));
                    }
                }
            }
        }
        return found.stream().distinct().toList();
    }

    /** The state of your own that a Flow goes to when its last try failed, or {@code null}. */
    private String afterRetries(String state) {
        String target = null;
        for (RetryRule each : flows.rules()) {
            if (each.type().equals(flow.type())) {
                if (state.equals(each.state())) {
                    return each.target();
                }
                target = each.state() == null ? each.target() : target;
            }
        }
        return target;
    }

    Known known(String state) {
        Known found = known.get(state);
        if (found == null) {
            found = look(state);
            known.put(state, found);
        }
        return found;
    }

    private Known look(String state) {
        List<Edge> next = edges.stream().filter(each -> each.source().equals(state)).toList();
        Set<Decision.Kind> ends = EnumSet.noneOf(Decision.Kind.class);
        boolean isUnread = false;
        boolean raises = false;
        for (Reading each : readings) {
            ends.addAll(each.ends(state));
            isUnread = isUnread || each.isByHand(state) || !reads(each, state);
            raises = raises || each.raises(state);
        }
        // A state without a handler is left by what can be read, or by something else.
        boolean isReserved = Sdk.RESERVED.containsKey(state);
        boolean isWaiting = !handled.contains(state) && !isReserved;
        return new Known(
                next,
                ends.stream().sorted().toList(),
                !ends.isEmpty() || raises || isUnread || isWaiting || isReserved,
                !isUnread && (!isWaiting || !next.isEmpty()));
    }

    /** Whether everything that a handler returns can be read. */
    static boolean reads(Reading reading, String state) {
        return Stream.concat(reading.computed().stream(), reading.unread().stream())
                .noneMatch(each -> each.state().equals(state));
    }

    /**
     * Every state that a Flow can come to from these.
     *
     * @param more ways that are not there, but that were meant
     */
    Set<String> reach(Collection<String> start, List<Edge> more) {
        Set<String> reached = new HashSet<>();
        Deque<String> waiting = new ArrayDeque<>(start);
        while (!waiting.isEmpty()) {
            String state = waiting.pop();
            if (reached.add(state)) {
                Stream.concat(known(state).next().stream(), more.stream())
                        .filter(each -> each.source().equals(state))
                        .forEach(each -> waiting.push(each.target()));
            }
        }
        return reached;
    }

    Set<String> reach(String start) {
        return reach(List.of(start), List.of());
    }

    /** Whether a Flow can leave a state and come back to it. */
    boolean comesAgain(String state) {
        // A step that is stored moves the Flow on. It does not run once more from there.
        List<String> ways =
                known(state).next().stream()
                        .filter(each -> each.by() != By.STEP || !each.target().equals(state))
                        .map(Edge::target)
                        .toList();
        return reach(ways, List.of()).contains(state);
    }

    /** Orders states as their handlers are in the code. */
    List<String> byLine(Collection<String> states) {
        Comparator<String> order =
                Comparator.comparing(
                        state ->
                                flow.handlers().containsKey(state)
                                        ? flow.handlers().get(state).place()
                                        : null,
                        Comparator.nullsLast(Place.IN_ORDER));
        return states.stream().sorted(order.thenComparing(Comparator.naturalOrder())).toList();
    }

    // Where Flows start

    /** The calls that start Flows of this type. */
    List<Start> starts() {
        return flows.starts().stream()
                .filter(
                        each ->
                                each.flow() == null
                                        ? each.type() != null && each.type().equals(flow.type())
                                        : each.flow().equals(flow)
                                                || starters.contains(each.flow()))
                .toList();
    }

    /**
     * Whether a Flow may start in the first state of a workflow. It does not when each start names
     * a state itself, as {@code client.create(...)} does.
     */
    boolean usesFirst(Workflow one) {
        List<Start> starts = starts();
        if (starters.contains(one)) {
            // start() of a workflow never names a state.
            return isFirstGiven(one) || starts.stream().anyMatch(each -> one.equals(each.flow()));
        }
        List<Start> own =
                starts.stream()
                        .filter(each -> each.flow() == null || one.equals(each.flow()))
                        .toList();
        // Without one of its own, another program starts them.
        return own.isEmpty()
                ? starts.isEmpty()
                : own.stream().anyMatch(each -> !each.namesAState());
    }

    static boolean isFirstGiven(Workflow one) {
        return !Syntax.isNull(Syntax.bare(Syntax.argument(one.place().node(), 1)));
    }

    /** The state without a handler that Flows of a workflow start in, or {@code null}. */
    String missingFirst(Workflow one) {
        return one.first() == null || !one.isMadeHere() || !usesFirst(one)
                ? null
                : one.first().texts().stream().filter(this::needsHandler).findFirst().orElse(null);
    }

    /** The state with a handler that Flows start in, as far as anybody can tell. */
    String begin() {
        return Stream.concat(starters.stream(), Stream.of(flow))
                .filter(each -> each.first() != null)
                .flatMap(each -> each.first().texts().stream())
                .filter(handled::contains)
                .findFirst()
                .orElseGet(this::firstHandler);
    }

    String firstHandler() {
        return family.stream()
                .flatMap(each -> each.order().stream())
                .findFirst()
                .orElse(Sdk.FIRST_STATE);
    }

    // What other code says about a state

    /** Whether nothing in the files handles a state, or moves Flows out of it. */
    boolean needsHandler(String state) {
        return !handled.contains(state)
                && !external.contains(state)
                && flows.signals().stream().noneMatch(each -> names(each.leaves(), state))
                && aboutType(flows.claimed()).stream()
                        .noneMatch(each -> names(each.states(), state))
                && flows.workflows().stream()
                        .noneMatch(
                                each -> !each.isMadeHere() && each.handlers().containsKey(state));
    }

    private static boolean names(Names names, String state) {
        return names != null && names.texts().contains(state);
    }

    /**
     * What other code says about Flows of this type. A call with a type and a state that both
     * cannot be read counts only in the same file. Elsewhere it would make every workflow doubtful,
     * and it is nearly always about something else.
     */
    List<Mention> aboutType(List<Mention> mentions) {
        return mentions.stream()
                .filter(
                        each -> {
                            boolean isAny = each.type() == null || flow.type() == null;
                            return isAny && (each.states() != null || isHere(each.file()))
                                    || each.type() != null && each.type().equals(flow.type());
                        })
                .toList();
    }

    private boolean isHere(SourceFile file) {
        return file.label().equals(flow.place().file().label());
    }

    /** Whether a handler or a signal for a state that is not found is really not there. */
    boolean isAllRead(String state, List<Place> leading) {
        if (family.stream().anyMatch(each -> !each.unread().isEmpty())) {
            return false;
        }
        List<SourceFile> doubts = new ArrayList<>();
        flows.signals().stream()
                .filter(each -> each.leaves() == null)
                .forEach(each -> doubts.add(each.place().file()));
        for (Mention each : aboutType(flows.claimed())) {
            if (each.states() == null) {
                if (each.type() != null) {
                    return false;
                }
                doubts.add(each.file());
            }
        }
        flows.workflows().stream()
                .filter(each -> !each.isMadeHere() && each.handlers().isEmpty())
                .forEach(each -> doubts.add(each.place().file()));
        // Code elsewhere that takes any state is about this one only when something names it.
        return doubts.stream().noneMatch(this::isHere)
                && (doubts.isEmpty() || !isNamedElsewhere(state, leading));
    }

    private boolean isNamedElsewhere(String state, List<Place> leading) {
        Program program = flows.project().program();
        Set<Tree> here = new HashSet<>(Set.of(flow.place().node()));
        leading.forEach(each -> here.add(each.node()));
        boolean[] found = {false};
        for (SourceFile file : program.files()) {
            Syntax.walk(
                    file.unit(),
                    node -> {
                        if (node instanceof LiteralTree text && state.equals(text.getValue())) {
                            boolean isHere = program.around(node).stream().anyMatch(here::contains);
                            found[0] = found[0] || !isHere;
                        }
                    });
        }
        return found[0];
    }
}
