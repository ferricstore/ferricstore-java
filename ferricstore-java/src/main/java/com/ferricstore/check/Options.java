package com.ferricstore.check;

import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.Tree;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.VariableElement;

/**
 * Reads the settings of this library: what {@code SignalOptions.builder("paid").ifState("new")}
 * says, also when the builder is in a variable, and what {@code new ChildSpec(...)} says.
 */
final class Options {
    private final Project project;

    Options(Project project) {
        this.project = project;
    }

    /** What some options say about a setting. A {@code null} says nothing. */
    Setting of(Value options, String name) {
        Search search = new Search(name);
        search.in(options, 0);
        return new Setting(
                search.found.stream()
                        .filter(each -> !Syntax.isNull(Syntax.bare(each.tree())))
                        .toList(),
                search.isOpen);
    }

    /** Whether a setting is named at all, also with {@code null}. */
    boolean isSet(Value options, String name) {
        Search search = new Search(name);
        search.in(options, 0);
        return !search.found.isEmpty();
    }

    /** What {@code options.statePolicy("new", policy)} and other settings with a name say. */
    List<Row> pairs(Value options, String name) {
        Search search = new Search(name);
        search.in(options, 0);
        return search.pairs;
    }

    /** The calls that are made on a variable, also in a chain: {@code options.a().b()}. */
    List<MethodInvocationTree> chainsOn(VariableElement variable) {
        List<MethodInvocationTree> found = new ArrayList<>();
        for (MethodInvocationTree each : project.index().uses(variable)) {
            Tree call = each;
            while (call instanceof MethodInvocationTree one) {
                found.add(one);
                Tree select = project.program().parent(call);
                call = select instanceof MemberSelectTree ? project.program().parent(select) : null;
            }
        }
        return found;
    }

    /** Looks for one setting. */
    private final class Search {
        private final String name;
        private final List<Value> found = new ArrayList<>();
        private final List<Row> pairs = new ArrayList<>();
        private final Set<Tree> seen = new HashSet<>();
        private boolean isOpen;

        Search(String name) {
            this.name = name;
        }

        void in(Value options, int depth) {
            Tree node = Syntax.bare(options.tree());
            if (node == null || depth > Project.MAX_DEPTH) {
                isOpen = true;
                return;
            }
            if (!seen.add(node)) {
                return;
            }
            if (node instanceof MethodInvocationTree || node instanceof NewClassTree) {
                String called = Sdk.nameOf(project.program().method(node));
                if (!called.isEmpty()) {
                    inCall(node, called, options, depth);
                    return;
                }
            }
            VariableElement variable = project.program().variable(node);
            if (variable != null) {
                project.options().chainsOn(variable).forEach(each -> note(each, options));
            }
            onward(node, options, depth);
        }

        private void onward(Tree node, Value options, int depth) {
            Possible all = project.values().of(options.with(node));
            isOpen = isOpen || all.open();
            for (Value each : all.values()) {
                if (each.tree() == null || each.tree().equals(node)) {
                    isOpen = true;
                } else {
                    in(each, depth + 1);
                }
            }
        }

        private void inCall(Tree call, String called, Value options, int depth) {
            List<String> names = Sdk.parametersOf(called, project.program().method(call));
            List<? extends ExpressionTree> given = Syntax.arguments(call);
            int place = names.indexOf(name);
            if (place >= 0 && place < given.size()) {
                found.add(options.with(given.get(place)));
            }
            Tree owner = Syntax.receiver(call);
            if (call instanceof MethodInvocationTree one && !Sdk.isStaticFactory(called)) {
                note(one, options);
                if (owner != null && project.program().classOf(owner) != null) {
                    boolean isBuilder =
                            Sdk.typeName(project.program().classOf(owner)).endsWith("Builder");
                    if (isBuilder) {
                        in(options.with(owner), depth + 1);
                    } else if (!isStatic(one)) {
                        isOpen = true;
                    }
                }
            }
        }

        private boolean isStatic(MethodInvocationTree call) {
            ExecutableElement method = project.program().method(call);
            return method.getModifiers().contains(javax.lang.model.element.Modifier.STATIC);
        }

        /** {@code options.state("paid")} */
        private void note(MethodInvocationTree call, Value options) {
            ExecutableElement method = project.program().method(call);
            if (method == null
                    || !method.getSimpleName().contentEquals(name)
                    || !Sdk.nameOf(method).contains("Builder.")) {
                return;
            }
            List<? extends ExpressionTree> given = call.getArguments();
            if (given.size() == 1) {
                found.add(options.with(given.get(0)));
            } else if (given.size() == 2) {
                pairs.add(new Row(options.with(given.get(0)), options.with(given.get(1))));
            }
        }
    }
}
