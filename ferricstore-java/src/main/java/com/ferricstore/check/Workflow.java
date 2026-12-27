package com.ferricstore.check;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** A call of {@code WorkflowClient.workflow} with the handlers that are added to it. */
final class Workflow {
    private final String name;
    private final String type;
    private final Place place;
    private final Names first;
    private final boolean isMadeHere;
    private final Map<String, Handler> handlers = new HashMap<>();
    private final List<Unread> unread = new ArrayList<>();

    /**
     * @param type {@code null} when it cannot be read
     * @param first the states where a Flow may start; {@code null} when that cannot be read
     * @param isMadeHere {@code false} for a parameter that nothing in the project gives
     */
    Workflow(String name, String type, Place place, Names first, boolean isMadeHere) {
        this.name = name;
        this.type = type;
        this.place = place;
        this.first = first;
        this.isMadeHere = isMadeHere;
    }

    /** Something that cannot be read before the program runs. */
    record Unread(Place place, String what) {}

    String name() {
        return name;
    }

    String type() {
        return type;
    }

    Place place() {
        return place;
    }

    Names first() {
        return first;
    }

    boolean isMadeHere() {
        return isMadeHere;
    }

    Map<String, Handler> handlers() {
        return handlers;
    }

    /** The last handler of a state is the one that counts. */
    void addHandler(String state, Handler handler) {
        handlers.put(state, handler);
    }

    /** What cannot be read. There may be more handlers then. */
    List<Unread> unread() {
        return unread;
    }

    void addUnread(Unread part) {
        unread.add(part);
    }

    /** The states, as their handlers are in the code. */
    List<String> order() {
        Comparator<String> byPlace =
                Comparator.comparing(state -> handlers.get(state).place(), Place.IN_ORDER);
        return handlers.keySet().stream()
                .sorted(byPlace.thenComparing(Comparator.naturalOrder()))
                .toList();
    }

    /** Whether another workflow is for the same Flows. */
    boolean hasTypeOf(Workflow other) {
        return type != null && type.equals(other.type);
    }
}
