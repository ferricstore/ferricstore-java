package com.ferricstore.check;

import com.ferricstore.check.Flows.Begin;
import com.ferricstore.check.Flows.Mention;
import com.ferricstore.check.Flows.RetryRule;
import com.ferricstore.check.Flows.Signal;
import com.ferricstore.check.Flows.Start;
import com.sun.source.tree.Tree;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/** Finds the calls outside of handlers that start, take and move Flows. */
final class Movers {
    private static final String TYPE = "type";
    private static final String STATE = "state";
    private static final String CLAIM = "claim";
    private static final String TO_STATE = "toState";
    private static final Names FIRST = Names.only(Sdk.FIRST_STATE);

    /** The place of {@code ifStates} in {@code signal(id, signal, transitionTo, ...)}. */
    private static final int IF_STATES = 5;

    private final Project project;
    private final Flows flows;
    private final Finder finder;

    Movers(Project project, Flows flows, Finder finder) {
        this.project = project;
        this.flows = flows;
        this.finder = finder;
    }

    void find() {
        project.index().calls().forEach(this::note);
    }

    private void note(Tree call) {
        Value first = argument(call, 0);
        switch (Sdk.nameOf(project.program().method(call))) {
            case "FerricStoreClient.signal" -> signal(call);
            case "FerricStoreClient.create", "FerricStoreClient.createMany" ->
                    start(call, first, STATE);
            case "FerricStoreClient.enqueue" -> start(call, argument(call, 1), STATE);
            case "FerricStoreClient.startAndClaim" -> start(call, first, "initialState");
            case "Workflow.start" ->
                    finder.workflowsOf(Value.of(Syntax.receiver(call), null))
                            .forEach(each -> flows.addStart(new Start(each, null, false, false)));
            case "FerricStoreClient.claimDue",
                    "FerricStoreClient.claimJobs",
                    "FerricStoreClient.reclaim",
                    "FerricStoreClient.reclaimJobs" ->
                    claim(first);
            case "FerricStoreClient.completeAndClaim",
                    "FerricStoreClient.completeAndClaimAsync",
                    "FerricStoreClient.openPushSubscription" ->
                    setting(first, CLAIM).values().forEach(this::claim);
            case "QueueClient.queue" -> queue(call);
            case "FerricStoreClient.transition",
                    "FerricStoreClient.transitionMany",
                    "FlowSteps.continueStep",
                    "FlowSteps.stepContinue" ->
                    enter(call, setting(first, TO_STATE));
            case "FlowSteps.runMany" -> run(call, first);
            case "FerricStoreClient.advance", "FerricStoreClient.advanceAsync" ->
                    enter(call, given(argument(call, 1)));
            case "FerricStoreClient.step", "FerricStoreClient.stepAsync" ->
                    enter(call, given(argument(call, 3)));
            case "FerricStoreClient.spawnChildren" ->
                    Stream.of("waitState", "success", "failure")
                            .forEach(each -> enter(call, setting(first, each)));
            case "FlowSchedules.create" ->
                    setting(argument(call, 1), "target")
                            .values()
                            .forEach(each -> target(call, each));
            case "FerricStoreClient.installPolicy" -> policy(first, argument(call, 1));
            case "ChildSpec.new" -> child(call);
            case "RetryPolicy.new" -> enter(call, setting(Value.of(call, null), "exhaustedTo"));
            default -> {
                // Other calls say nothing about states.
            }
        }
    }

    private static Value argument(Tree call, int place) {
        return Value.of(Syntax.argument(call, place), null);
    }

    private static Setting given(Value value) {
        return new Setting(List.of(value), false);
    }

    private Setting setting(Value options, String name) {
        return project.options().of(options, name);
    }

    private String text(Setting setting) {
        return project.texts().one(setting);
    }

    private static boolean isNamed(Setting setting) {
        return !setting.isEmpty();
    }

    private static boolean isGiven(Value value) {
        return value.tree() != null && !Syntax.isNull(Syntax.bare(value.tree()));
    }

    private void signal(Tree call) {
        Value options = argument(call, 1);
        boolean isShort = Syntax.arguments(call).size() == 2;
        Value target = argument(call, 2);
        Setting enters = isShort ? setting(options, "transitionTo") : given(target);
        if (isShort ? enters.isEmpty() : !isGiven(target)) {
            return; // It only leaves a note.
        }
        List<Names> parts = new ArrayList<>();
        if (isShort) {
            Setting one = setting(options, "ifState");
            Setting many = setting(options, "ifStates");
            one.values().forEach(each -> parts.add(project.texts().of(each)));
            many.values().forEach(each -> parts.add(project.texts().list(each)));
            if (one.open() || many.open()) {
                parts.add(null);
            }
        } else if (isGiven(argument(call, IF_STATES))) {
            parts.add(project.texts().list(argument(call, IF_STATES)));
        }
        flows.addSignal(
                new Signal(
                        Names.either(parts, true),
                        project.texts().of(enters),
                        project.program().place(call)));
    }

    private void start(Tree call, Value options, String stateName) {
        String type = text(setting(options, TYPE));
        Setting state = setting(options, stateName);
        boolean namesAPartition = isNamed(setting(options, "partitionKey"));
        flows.addStart(new Start(null, type, isNamed(state), namesAPartition));
        Names states = isNamed(state) ? project.texts().of(state) : FIRST;
        if (isNamed(state) || type != null) {
            mention(flows.entered(), options.tree(), type, states);
        }
        begin(call, type, states, isNamed(state), ".state(\"STATE\")");
    }

    private void begin(Tree call, String type, Names states, boolean isNamed, String naming) {
        if (type != null && states != null) {
            Place place = project.program().place(call);
            flows.addBegin(new Begin(type, states, isNamed, naming, place));
        }
    }

    private void claim(Value options) {
        String type = text(setting(options, TYPE));
        Setting one = setting(options, STATE);
        Setting many = setting(options, "states");
        for (Value each : one.values()) {
            mention(flows.claimed(), options.tree(), type, project.texts().of(each));
        }
        for (Value each : many.values()) {
            mention(flows.claimed(), options.tree(), type, project.texts().list(each));
        }
        if (one.open() || many.open()) {
            mention(flows.claimed(), options.tree(), type, null);
        } else if (one.isEmpty() && many.isEmpty()) {
            // A state that is not given is the first one, and null takes a Flow in any state.
            boolean isAny = project.options().isSet(options, STATE);
            mention(flows.claimed(), options.tree(), type, isAny ? null : FIRST);
        }
    }

    private void queue(Tree call) {
        String type = project.texts().one(argument(call, 0));
        Names states = isGiven(argument(call, 1)) ? project.texts().of(argument(call, 1)) : FIRST;
        mention(flows.claimed(), call, type, states);
        mention(flows.entered(), call, type, states);
    }

    private void run(Tree call, Value options) {
        String type = text(setting(options, TYPE));
        for (Value each : setting(options, "states").values()) {
            mention(flows.entered(), call, type, project.texts().list(each));
        }
    }

    private void enter(Tree node, Setting states) {
        if (isNamed(states)) {
            mention(flows.entered(), node, null, project.texts().of(states));
        }
    }

    /** What a schedule makes. */
    private void target(Tree call, Value target) {
        List<Row> rows = project.tables().rows(target);
        if (rows == null) {
            mention(flows.entered(), target.tree(), null, null);
            return;
        }
        String type = null;
        Names states = FIRST;
        boolean isNamed = false;
        for (Row each : rows) {
            String key = each.key() == null ? null : project.texts().one(each.key());
            if (TYPE.equals(key)) {
                type = project.texts().one(each.value());
            } else if (STATE.equals(key)) {
                states = project.texts().of(each.value());
                isNamed = true;
            }
        }
        begin(call, type, states, isNamed, "\"state\", \"STATE\" in the target");
        mention(flows.entered(), target.tree(), type, states);
    }

    private void child(Tree made) {
        String type = text(setting(Value.of(made, null), TYPE));
        mention(flows.entered(), made, type, FIRST);
        if (type != null) {
            flows.addChildType(type);
        }
    }

    private void mention(List<Mention> mentions, Tree node, String type, Names states) {
        if (node != null) {
            mentions.add(new Mention(type, states, project.program().fileOf(node)));
        }
    }

    // Where the last try leads to

    private void policy(Value flowType, Value options) {
        String type = project.texts().one(flowType);
        if (type == null) {
            return;
        }
        String state = text(setting(options, STATE));
        setting(options, "retry").values().forEach(each -> rule(type, state, each));
        for (Row each : project.options().pairs(options, "statePolicy")) {
            retryOf(type, each);
        }
        for (Value table : setting(options, "statePolicies").values()) {
            List<Row> rows = project.tables().rows(table);
            if (rows != null) {
                rows.stream()
                        .filter(each -> each.key() != null)
                        .forEach(each -> retryOf(type, each));
            }
        }
    }

    private void retryOf(String type, Row policy) {
        String state = project.texts().one(policy.key());
        if (state != null) {
            setting(policy.value(), "retry").values().forEach(each -> rule(type, state, each));
        }
    }

    private void rule(String type, String state, Value policy) {
        String target = text(setting(policy, "exhaustedTo"));
        if (target != null && !Sdk.RESERVED.containsKey(target)) {
            flows.addRule(new RetryRule(type, state, target));
        }
    }
}
