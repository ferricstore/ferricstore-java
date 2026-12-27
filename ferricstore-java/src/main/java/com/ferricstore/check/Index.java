package com.ferricstore.check;

import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.CompoundAssignmentTree;
import com.sun.source.tree.EnhancedForLoopTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.MemberReferenceTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.UnaryTree;
import com.sun.source.tree.VariableTree;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;

/** Says where each variable gets its values, and where each method is called. */
final class Index {
    private final Program program;
    private final Map<VariableElement, List<Assignment>> assigned = new HashMap<>();
    private final Map<ExecutableElement, List<Tree>> callers = new HashMap<>();
    private final Map<ExecutableElement, List<Tree>> references = new HashMap<>();
    private final Map<VariableElement, Parameter> parameters = new HashMap<>();
    private final Map<VariableElement, List<MethodInvocationTree>> uses = new HashMap<>();
    private final Map<VariableElement, List<Tree>> receivers = new HashMap<>();
    private final Map<TypeElement, List<Tree>> lambdas = new HashMap<>();
    private final List<Tree> calls = new ArrayList<>();
    private final List<Tree> allReferences = new ArrayList<>();

    Index(Program program) {
        this.program = program;
        for (Map.Entry<ExecutableElement, MethodTree> each : program.methods().entrySet()) {
            noteParameters(each.getKey());
        }
        for (SourceFile file : program.files()) {
            Syntax.walk(file.unit(), this::note);
        }
    }

    /**
     * One place where a variable or a field gets a value.
     *
     * @param from the expression it comes from; {@code null} when nobody can tell
     * @param isPart whether it is one of the things in {@code from}, as in a loop
     * @param place where that is
     */
    record Assignment(Tree from, boolean isPart, Tree place) {}

    /** A parameter of a method: which method, and which of its parameters. */
    record Parameter(ExecutableElement method, int place, boolean isRest) {}

    List<Assignment> assigned(VariableElement variable) {
        return assigned.getOrDefault(variable, List.of());
    }

    Parameter parameter(VariableElement variable) {
        return parameters.get(variable);
    }

    /** The calls of a method, and for a constructor each {@code new}. */
    List<Tree> callers(ExecutableElement method) {
        return callers.getOrDefault(method, List.of());
    }

    /** Where a method is named without being called, as in {@code this::charge}. */
    List<Tree> references(ExecutableElement method) {
        return references.getOrDefault(method, List.of());
    }

    /** Every {@code this::charge}, as they are in the files. */
    List<Tree> allReferences() {
        return allReferences;
    }

    /** What is called on a variable. */
    List<MethodInvocationTree> uses(VariableElement variable) {
        return uses.getOrDefault(variable, List.of());
    }

    /** The calls that get a variable as an argument. */
    List<Tree> receivers(VariableElement variable) {
        return receivers.getOrDefault(variable, List.of());
    }

    boolean hasLambdaFor(TypeElement type) {
        return lambdas.containsKey(type);
    }

    /** Every call and every {@code new}, as they are in the files. */
    List<Tree> calls() {
        return calls;
    }

    private void noteParameters(ExecutableElement method) {
        List<? extends VariableElement> all = method.getParameters();
        for (int place = 0; place < all.size(); place++) {
            boolean isRest = method.isVarArgs() && place == all.size() - 1;
            parameters.put(all.get(place), parameter(method, place, isRest));
        }
    }

    private static Parameter parameter(ExecutableElement method, int place, boolean isRest) {
        return new Parameter(method, place, isRest);
    }

    private void note(Tree node) {
        if (node instanceof MethodInvocationTree call) {
            noteCall(call);
            if (call.getMethodSelect() instanceof MemberSelectTree select) {
                VariableElement owner = program.variable(select.getExpression());
                if (owner != null) {
                    uses.computeIfAbsent(owner, key -> new ArrayList<>()).add(call);
                }
            }
        } else if (node instanceof NewClassTree made) {
            noteCall(made);
        } else if (node instanceof MemberReferenceTree reference) {
            ExecutableElement method = program.method(reference);
            if (method != null) {
                references.computeIfAbsent(method, key -> new ArrayList<>()).add(reference);
            }
            allReferences.add(reference);
            noteLambda(reference);
        } else if (node instanceof LambdaExpressionTree lambda) {
            noteLambda(lambda);
        } else {
            noteAssignment(node);
        }
    }

    private void noteCall(Tree call) {
        calls.add(call);
        ExecutableElement method = program.method(call);
        if (method != null) {
            callers.computeIfAbsent(method, key -> new ArrayList<>()).add(call);
        }
        Syntax.arguments(call).stream()
                .map(program::variable)
                .filter(Objects::nonNull)
                .forEach(
                        given ->
                                receivers
                                        .computeIfAbsent(given, key -> new ArrayList<>())
                                        .add(call));
    }

    private void noteLambda(Tree node) {
        TypeElement type = program.classOf(node);
        if (type != null) {
            lambdas.computeIfAbsent(type, key -> new ArrayList<>()).add(node);
        }
    }

    private void noteAssignment(Tree node) {
        if (node instanceof VariableTree declared) {
            VariableElement variable = program.variable(declared);
            boolean isCaught =
                    variable != null && variable.getKind() == ElementKind.EXCEPTION_PARAMETER;
            if (declared.getInitializer() != null || isCaught) {
                give(declared, new Assignment(declared.getInitializer(), false, declared));
            }
        } else if (node instanceof AssignmentTree given) {
            give(given.getVariable(), new Assignment(given.getExpression(), false, given));
        } else if (node instanceof CompoundAssignmentTree changed) {
            give(changed.getVariable(), new Assignment(null, false, changed));
        } else if (node instanceof EnhancedForLoopTree loop) {
            give(loop.getVariable(), new Assignment(loop.getExpression(), true, loop));
        } else if (node instanceof UnaryTree changed && isCount(node.getKind())) {
            give(changed.getExpression(), new Assignment(null, false, changed));
        }
    }

    private static boolean isCount(Tree.Kind kind) {
        return switch (kind) {
            case POSTFIX_INCREMENT, POSTFIX_DECREMENT, PREFIX_INCREMENT, PREFIX_DECREMENT -> true;
            default -> false;
        };
    }

    private void give(Tree target, Assignment given) {
        VariableElement variable = program.variable(target);
        if (variable != null) {
            assigned.computeIfAbsent(variable, key -> new ArrayList<>()).add(given);
        }
    }
}
