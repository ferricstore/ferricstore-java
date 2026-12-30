package com.ferricstore.check;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Everything that the code of a project says about its workflows. */
final class Flows {
    private final Project project;
    private final List<Workflow> workflows = new ArrayList<>();
    private final List<Signal> signals = new ArrayList<>();
    private final List<Mention> claimed = new ArrayList<>();
    private final List<Mention> entered = new ArrayList<>();
    private final List<Start> starts = new ArrayList<>();
    private final List<Workflow> starters = new ArrayList<>();
    private final List<Begin> begins = new ArrayList<>();
    private final List<RetryRule> rules = new ArrayList<>();
    private final Set<String> childTypes = new HashSet<>();

    private Flows(Project project) {
        this.project = project;
    }

    /** Reads them. */
    static Flows in(Project project) {
        Flows flows = new Flows(project);
        Finder finder = new Finder(project);
        finder.find().forEach(flows.workflows::add);
        new Movers(project, flows, finder).find();
        for (Workflow each : flows.workflows) {
            if (each.handlers().isEmpty() && each.unread().isEmpty()) {
                flows.starters.add(each);
            }
        }
        flows.workflows.removeAll(flows.starters);
        return flows;
    }

    /**
     * A call that moves a Flow. A {@code null} stands for states that cannot be read, or for any.
     */
    record Signal(Names leaves, Names enters, Place place) {}

    /**
     * States that code names which is no workflow.
     *
     * @param type the type of the Flows; {@code null} for any or an unknown one
     * @param states {@code null} for any, or when they cannot be read
     */
    record Mention(String type, Names states, SourceFile file) {}

    /**
     * A call that makes a Flow.
     *
     * @param flow the workflow that it is called on, or {@code null}
     */
    record Start(Workflow flow, String type, boolean namesAState, boolean namesAPartition) {}

    /**
     * A call that puts a new Flow in a state by itself, whatever its workflow says.
     *
     * @param naming how to write the state there, with STATE in its place
     * @param isNamed {@code false} when the state is left out, and is {@code queued}
     */
    record Begin(String type, Names states, boolean isNamed, String naming, Place place) {}

    /**
     * Where a Flow goes when its last try failed.
     *
     * @param state the state it is for; {@code null} for all of them
     */
    record RetryRule(String type, String state, String target) {}

    Project project() {
        return project;
    }

    List<Workflow> workflows() {
        return workflows;
    }

    List<Signal> signals() {
        return signals;
    }

    void addSignal(Signal signal) {
        signals.add(signal);
    }

    /** The states that other code takes Flows from. */
    List<Mention> claimed() {
        return claimed;
    }

    /** The states that other code puts Flows in. */
    List<Mention> entered() {
        return entered;
    }

    List<Start> starts() {
        return starts;
    }

    void addStart(Start start) {
        starts.add(start);
    }

    /** Workflows without handlers: a program makes one to start Flows with it. */
    List<Workflow> starters() {
        return starters;
    }

    List<Begin> begins() {
        return begins;
    }

    void addBegin(Begin begin) {
        begins.add(begin);
    }

    List<RetryRule> rules() {
        return rules;
    }

    void addRule(RetryRule rule) {
        rules.add(rule);
    }

    /** The types of the Flows that parents start. */
    Set<String> childTypes() {
        return childTypes;
    }

    void addChildType(String type) {
        childTypes.add(type);
    }
}
