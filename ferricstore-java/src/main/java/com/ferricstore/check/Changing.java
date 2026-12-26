package com.ferricstore.check;

import com.sun.source.tree.ConditionalExpressionTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.IfTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.MemberReferenceTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.Tree;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.VariableElement;

/** Finds the part of a value that is another one when the same code runs again. */
final class Changing {
    /** Methods that give something else each time. */
    private static final Pattern CHANGES =
            Pattern.compile(
                    "java\\.util\\.UUID\\.randomUUID"
                            + "|java\\.lang\\.Math\\.random"
                            + "|java\\.util\\.(Random|SplittableRandom|concurrent\\.ThreadLocalRandom"
                            + "|random\\.RandomGenerator)\\.next\\w*"
                            + "|java\\.security\\.SecureRandom\\.(next\\w*|generateSeed)"
                            + "|java\\.lang\\.System\\.(currentTimeMillis|nanoTime)"
                            + "|java\\.time\\.(Instant|LocalDateTime|LocalTime|ZonedDateTime"
                            + "|OffsetDateTime)\\.now"
                            + "|java\\.time\\.(Clock|InstantSource)\\.(millis|instant)"
                            + "|org\\.apache\\.commons\\.(lang3|text)\\.Random\\w+\\.\\w+"
                            + "|com\\.github\\.f4b6a3\\.\\w+\\.\\w+Creator\\.get(?!NameBased)\\w+"
                            + "|com\\.aventrix\\.jnanoid\\.jnanoid\\.NanoIdUtils\\.randomNanoId"
                            + "|com\\.github\\.ksuid\\.Ksuid\\.newKsuid"
                            + "|org\\.springframework\\.util\\.\\w*IdGenerator\\.generateId");

    /** Parts of a Flow that differ when the same handler runs again. */
    private static final Pattern CHANGES_WITH_THE_TRY =
            Pattern.compile(
                    "(ClaimedFlow|ClaimedItem|FlowRecord)\\.(leaseToken|fencingToken|version)");

    private final Project project;
    private final Program program;

    Changing(Project project) {
        this.project = project;
        program = project.program();
    }

    /** That part, such as {@code UUID.randomUUID()}, or {@code null}. */
    Tree partOf(Value given) {
        return partOf(given, new HashSet<>(), 0);
    }

    private Tree partOf(Value given, Set<Tree> seen, int depth) {
        Tree node = Syntax.bare(given.tree());
        if (node == null
                || depth > Project.MAX_DEPTH
                || node instanceof LambdaExpressionTree
                || node instanceof MemberReferenceTree
                || !seen.add(node)) {
            return null;
        }
        if (node instanceof ConditionalExpressionTree choice) {
            // "stored == null ? newKey() : stored" may give the one that is stored.
            Tree first = partOf(given.with(choice.getTrueExpression()), seen, depth + 1);
            Tree second = partOf(given.with(choice.getFalseExpression()), seen, depth + 1);
            return first == null || second == null ? null : first;
        }
        if (node instanceof MethodInvocationTree || node instanceof NewClassTree) {
            return partOfCall(node, given.with(node), seen, depth);
        }
        VariableElement variable = program.variable(node);
        if (variable != null) {
            return partOfVariable(variable, given.with(node), seen, depth);
        }
        return first(
                Syntax.partsOf(node).stream()
                        .filter(ExpressionTree.class::isInstance)
                        .map(given::with),
                seen,
                depth);
    }

    private Tree first(Stream<Value> parts, Set<Tree> seen, int depth) {
        return parts.map(each -> partOf(each, seen, depth + 1))
                .filter(Objects::nonNull)
                .findFirst()
                .orElse(null);
    }

    private Tree partOfCall(Tree call, Value given, Set<Tree> seen, int depth) {
        ExecutableElement method = program.method(call);
        String name = method == null ? "" : Program.nameOf(method);
        String own = Sdk.nameOf(method);
        boolean isNow = "java.util.Date.new".equals(name) && Syntax.arguments(call).isEmpty();
        if (isNow
                || CHANGES.matcher(name).matches()
                || CHANGES_WITH_THE_TRY.matcher(own).matches()) {
            return call;
        }
        if (!own.isEmpty()) {
            return null; // It gives what is stored with the Flow.
        }
        if (call instanceof MethodInvocationTree made) {
            Function run = project.functions().callee(made, given.scope(), 0);
            if (run != null) {
                return first(
                        Syntax.returned(run.node()).stream()
                                .map(each -> Value.of(each, run.scope())),
                        seen,
                        depth);
            }
            // "order.key()" of a record, and "keys.get(name)" of a table.
            List<Value> known = project.values().of(given).values();
            if (known.stream().noneMatch(each -> call.equals(each.tree()))) {
                return first(known.stream(), seen, depth);
            }
        }
        Tree owner = Syntax.receiver(call);
        return first(
                Stream.concat(
                        Stream.ofNullable(owner).map(given::with),
                        Syntax.arguments(call).stream().map(given::with)),
                seen,
                depth);
    }

    private Tree partOfVariable(VariableElement variable, Value given, Set<Tree> seen, int depth) {
        Value bound = Scope.lookup(given.scope(), variable);
        if (bound != null) {
            return partOf(bound, seen, depth + 1);
        }
        for (Tree call : project.index().receivers(variable)) {
            // "random.nextBytes(token)" fills it with something else each time.
            ExecutableElement method = program.method(call);
            if (method != null && method.getSimpleName().contentEquals("nextBytes")) {
                return call;
            }
        }
        List<Index.Assignment> assigned = project.index().assigned(variable);
        if (assigned.isEmpty()) {
            Stream<Value> callers = project.values().of(given).values().stream();
            return first(callers, seen, depth);
        }
        Scope scope = variable.getKind() == ElementKind.FIELD ? null : given.scope();
        return first(
                assigned.stream()
                        .filter(each -> !each.isPart() && !isOnlyWhenMissing(each, variable))
                        .map(each -> Value.of(each.from(), scope)),
                seen,
                depth);
    }

    /** {@code if (key == null) { key = newKey(); }}: it may be the one that is stored. */
    private boolean isOnlyWhenMissing(Index.Assignment given, VariableElement variable) {
        boolean[] found = {false};
        for (Tree around : program.around(given.place())) {
            if (around instanceof IfTree choice) {
                Syntax.walk(
                        choice.getCondition(),
                        part -> found[0] = found[0] || variable.equals(program.variable(part)));
            }
        }
        return found[0];
    }
}
