package com.ferricstore.check;

import com.sun.source.tree.Tree;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** What the handlers of a workflow do. */
final class Reading {
    private final Set<Edge> edges = new LinkedHashSet<>();
    private final Map<String, Set<Decision.Kind>> ends = new HashMap<>();
    private final Set<String> raises = new HashSet<>();
    private final Set<String> byHand = new HashSet<>();
    private final Set<At> computed = new LinkedHashSet<>();
    private final Set<At> unread = new LinkedHashSet<>();
    private final Map<Tree, Dropped> dropped = new LinkedHashMap<>();
    private final List<Empty> empty = new ArrayList<>();
    private final Map<CallKey, CallMade> calls = new LinkedHashMap<>();

    /** How a Flow comes from one state to another. */
    enum By {
        TRANSITION,
        STEP,
        WAIT,
        CHILDREN,
        RETRIES,
        SIGNAL;

        String text() {
            return name().toLowerCase(java.util.Locale.ROOT);
        }
    }

    /**
     * A way from one state to another, and the code that opens it.
     *
     * @param waits whether the Flow is due only later
     */
    record Edge(String source, String target, By by, Place place, boolean isSure, boolean waits) {}

    /** A piece of code, and the state in which the Flow comes there. */
    record At(String state, Place place) {}

    /** A decision that nothing returns. */
    record Dropped(At at, Decision decision, boolean isSure) {}

    /**
     * A return without a decision.
     *
     * @param isStage whether {@code null} stands in place of the whole {@code CompletionStage}
     */
    record Empty(At at, boolean isSure, boolean isStage) {}

    /** One way to a call. */
    record CallKey(Tree call, Tree root, Way way) {}

    /**
     * A call that a handler makes, and what is known of the way there.
     *
     * @param context what the {@code WorkflowContext} is called there, or {@code null}
     * @param root the method or the handler that it is in
     * @param states every state in which the Flow comes there
     */
    record CallMade(
            Tree call, Scope scope, String context, Tree root, Way way, Set<String> states) {}

    Set<Edge> edges() {
        return edges;
    }

    /** How the handlers end or hold the Flow in a state. */
    Set<Decision.Kind> ends(String state) {
        return ends.getOrDefault(state, Set.of());
    }

    boolean raises(String state) {
        return raises.contains(state);
    }

    /** Whether other code may move the Flow from here. */
    boolean isByHand(String state) {
        return byHand.contains(state);
    }

    /** Where the name of the next state cannot be read. */
    Set<At> computed() {
        return computed;
    }

    /** Where nobody can tell what is decided. */
    Set<At> unread() {
        return unread;
    }

    List<Dropped> dropped() {
        return List.copyOf(dropped.values());
    }

    List<Empty> empty() {
        return empty;
    }

    List<CallMade> calls() {
        return List.copyOf(calls.values());
    }

    void addEdges(List<String> sources, Names targets, By by, Place place, boolean waits) {
        for (String source : sources) {
            for (String target : targets.texts()) {
                edges.add(new Edge(source, target, by, place, targets.sure(), waits));
            }
        }
    }

    void addEnd(String state, Decision.Kind how) {
        ends.computeIfAbsent(state, key -> EnumSet.noneOf(Decision.Kind.class)).add(how);
    }

    void addRaises(List<String> states) {
        raises.addAll(states);
    }

    void addByHand(List<String> states) {
        byHand.addAll(states);
    }

    void addComputed(List<String> states, Place place) {
        states.forEach(state -> computed.add(new At(state, place)));
    }

    void addUnread(String state, Place place) {
        unread.add(new At(state, place));
    }

    void addDropped(Dropped one) {
        dropped.putIfAbsent(one.at().place().node(), one);
    }

    void addEmpty(Empty one) {
        empty.add(one);
    }

    void addCall(CallMade one, List<String> states) {
        CallKey key = new CallKey(one.call(), one.root(), one.way());
        calls.computeIfAbsent(key, first -> one).states().addAll(states);
    }

    static Set<String> noStates() {
        return new TreeSet<>();
    }
}
