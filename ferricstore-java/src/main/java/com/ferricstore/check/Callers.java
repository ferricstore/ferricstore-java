package com.ferricstore.check;

import com.sun.source.tree.EnhancedForLoopTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;

/**
 * Says what the parameters and the loop variables around a call may be: one scope for each caller,
 * and for each row of a table.
 */
final class Callers {
    private static final int MAX_CALLS = 5;
    private static final List<Scope> NOTHING_KNOWN = Collections.singletonList(null);

    private final Project project;

    Callers(Project project) {
        this.project = project;
    }

    List<Scope> scopesOf(Tree call) {
        return scopesOf(call, 0);
    }

    private List<Scope> scopesOf(Tree call, int depth) {
        List<Tree> loops = new ArrayList<>();
        MethodTree declared = null;
        for (Tree around : project.program().around(call)) {
            if (around instanceof EnhancedForLoopTree || isGivenToEach(around)) {
                loops.add(around);
            } else if (around instanceof MethodTree method) {
                declared = method;
                break;
            }
        }
        List<Scope> scopes = declared == null ? NOTHING_KNOWN : ofMethod(declared, depth);
        for (int place = loops.size() - 1; place >= 0; place--) {
            scopes = rows(loops.get(place), scopes);
        }
        return scopes;
    }

    private List<Scope> ofMethod(MethodTree declared, int depth) {
        ExecutableElement method = project.program().method(declared);
        List<Tree> callers =
                method == null || depth >= MAX_CALLS ? List.of() : project.index().callers(method);
        List<Scope> found = new ArrayList<>();
        for (Tree caller : callers) {
            for (Scope around : scopesOf(caller, depth + 1)) {
                Function made = called(caller, method, declared, around);
                if (made != null) {
                    found.add(made.scope());
                }
            }
        }
        return found.isEmpty() ? NOTHING_KNOWN : found;
    }

    private Function called(
            Tree call, ExecutableElement method, MethodTree declared, Scope around) {
        return call instanceof MethodInvocationTree one && !Syntax.isThis(one.getMethodSelect())
                ? project.functions().callee(one, around, 0)
                : project.functions().bind(method, declared, call, Value.of(call, around));
    }

    /** {@code handlers.forEach((state, handler) -> ...)} */
    private boolean isGivenToEach(Tree node) {
        return node instanceof LambdaExpressionTree
                && project.program().parent(node) instanceof MethodInvocationTree call
                && isForEach(call);
    }

    boolean isForEach(MethodInvocationTree call) {
        ExecutableElement method = project.program().method(call);
        return method != null
                && method.getSimpleName().contentEquals("forEach")
                && Syntax.receiver(call) != null;
    }

    /** Binds the variables of a loop to each row of the table that it goes through. */
    private List<Scope> rows(Tree loop, List<Scope> scopes) {
        List<Scope> found = new ArrayList<>();
        for (Scope around : scopes) {
            List<Row> rows = project.tables().rows(Value.of(tableOf(loop), around));
            if (rows == null || rows.isEmpty()) {
                return scopes;
            }
            rows.forEach(each -> found.add(new Scope(around, given(loop, each))));
        }
        return found;
    }

    private ExpressionTree tableOf(Tree loop) {
        return loop instanceof EnhancedForLoopTree each
                ? each.getExpression()
                : Syntax.receiver(project.program().parent(loop));
    }

    private Map<Element, Value> given(Tree loop, Row row) {
        List<? extends VariableTree> names =
                loop instanceof EnhancedForLoopTree each
                        ? List.of(each.getVariable())
                        : Syntax.parametersOf(loop);
        Map<Element, Value> given = new HashMap<>();
        if (names.size() == 2 && row.key() != null) {
            given.put(project.program().element(names.get(0)), row.key());
        }
        if (!names.isEmpty()) {
            given.put(project.program().element(names.get(names.size() - 1)), row.value());
        }
        given.remove(null);
        return given;
    }
}
