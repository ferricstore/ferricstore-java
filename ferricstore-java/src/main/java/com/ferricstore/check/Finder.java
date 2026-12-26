package com.ferricstore.check;

import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.MemberReferenceTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.Tree;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.lang.model.element.VariableElement;

/** Finds the workflows of a project, and the handlers of each. */
final class Finder {
    private static final Set<String> STATE = Set.of("Workflow.state", "Workflow.stateAsync");

    private final Project project;
    private final Program program;
    private final Callers callers;
    private final Map<Tree, Workflow> workflows = new LinkedHashMap<>();

    Finder(Project project) {
        this.project = project;
        program = project.program();
        callers = new Callers(project);
    }

    List<Workflow> find() {
        List<Tree> calls = project.index().calls();
        for (Tree call : calls) {
            if ("WorkflowClient.workflow".equals(nameOf(call))) {
                workflows.put(call, workflow(call));
            }
        }
        // In a chain of calls the last one is the outermost.
        List<Tree> states =
                calls.stream()
                        .filter(each -> STATE.contains(nameOf(each)))
                        .sorted(Comparator.comparing(program::place, Place.IN_ORDER))
                        .toList();
        for (Tree call : states) {
            for (Scope around : callers.scopesOf(call)) {
                Tree state = Syntax.argument(call, 0);
                Tree run = Syntax.argument(call, 1);
                handler(call, Value.of(state, around), Value.of(run, around), around);
            }
        }
        project.index().allReferences().forEach(this::handlersOfTable);
        return List.copyOf(workflows.values());
    }

    private String nameOf(Tree call) {
        return Sdk.nameOf(program.method(call));
    }

    private Workflow workflow(Tree call) {
        ExpressionTree type = Syntax.argument(call, 0);
        ExpressionTree first = Syntax.argument(call, 1);
        String text = project.texts().one(Value.of(type, null));
        return new Workflow(
                text == null ? program.code(type) : text,
                text,
                program.place(call),
                Syntax.isNull(Syntax.bare(first))
                        ? Names.only(Sdk.FIRST_STATE)
                        : project.texts().of(Value.of(first, null)),
                true);
    }

    /** The workflows that an expression stands for. */
    List<Workflow> workflowsOf(Value given) {
        List<Workflow> found = new ArrayList<>();
        Set<Tree> seen = new HashSet<>();
        Deque<Value> waiting = new ArrayDeque<>(List.of(given));
        while (!waiting.isEmpty()) {
            Value each = waiting.remove();
            if (each.tree() == null || !seen.add(each.tree())) {
                continue;
            }
            for (Value made : project.values().of(each).values()) {
                Workflow flow = workflows.get(made.tree());
                if (flow != null && !found.contains(flow)) {
                    found.add(flow);
                } else if (STATE.contains(nameOf(made.tree()))) {
                    waiting.add(made.with(Syntax.receiver(made.tree())));
                }
            }
        }
        return found;
    }

    private void handler(Tree call, Value state, Value run, Scope around) {
        boolean isAsync = nameOf(call).endsWith("Async");
        Tree owner =
                call instanceof MemberReferenceTree reference
                        ? reference.getQualifierExpression()
                        : Syntax.receiver(call);
        if (owner == null) {
            return;
        }
        Names states = project.texts().of(state);
        List<Function> found =
                project.functions()
                        .of(
                                run,
                                project.functions()
                                        .onlyMethod(
                                                program.method(call)
                                                        .getParameters()
                                                        .get(1)
                                                        .asType()));
        Function one = found.size() == 1 ? found.get(0) : null;
        Place place = one == null ? program.place(call) : program.placeOfHandler(call, one.node());
        List<Workflow> owners = workflowsOf(Value.of(owner, around));
        // The last handler of a state is the one that counts.
        Handler made = new Handler(one, place, isAsync);
        Workflow.Unread unread = new Workflow.Unread(place, "the name of the state");
        for (Workflow flow : owners.isEmpty() ? List.of(partOfAWorkflow(owner)) : owners) {
            if (states == null || !states.sure()) {
                flow.unread().add(unread);
            } else {
                states.texts().forEach(each -> flow.handlers().put(each, made));
            }
        }
    }

    /** {@code handlers.forEach(orders::state)} */
    private void handlersOfTable(Tree reference) {
        if (!STATE.contains(nameOf(reference))
                || !(program.parent(reference) instanceof MethodInvocationTree call)
                || !callers.isForEach(call)) {
            return;
        }
        for (Scope around : callers.scopesOf(call)) {
            List<Row> rows = project.tables().rows(Value.of(Syntax.receiver(call), around));
            if (rows == null || rows.stream().anyMatch(each -> each.key() == null)) {
                handler(reference, Value.UNKNOWN, Value.UNKNOWN, around);
            } else {
                rows.forEach(each -> handler(reference, each.key(), each.value(), around));
            }
        }
    }

    /**
     * Stands for a workflow that is made elsewhere, such as one that a method gets from another
     * library.
     */
    private Workflow partOfAWorkflow(Tree given) {
        Tree owner = Syntax.bare(given);
        while (STATE.contains(nameOf(owner)) && Syntax.receiver(owner) != null) {
            owner = Syntax.bare(Syntax.receiver(owner));
        }
        VariableElement variable = program.variable(owner);
        for (Workflow flow : workflows.values()) {
            if (!flow.isMadeHere()
                    && variable != null
                    && variable.equals(program.variable(flow.place().node()))) {
                return flow;
            }
        }
        Place place = program.place(owner);
        Workflow made = new Workflow(program.code(owner), null, place, null, false);
        made.unread().add(new Workflow.Unread(place, "which workflow this is"));
        workflows.put(owner, made);
        return made;
    }
}
