package com.ferricstore.check;

import com.sun.source.tree.ArrayAccessTree;
import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.ConditionalExpressionTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.SwitchExpressionTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import java.util.ArrayList;
import java.util.List;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;

/**
 * Finds what an expression may stand for: it goes through variables, parameters, fields, tables and
 * methods of the project.
 */
final class Values {
    private final Project project;

    Values(Project project) {
        this.project = project;
    }

    Possible of(Value given) {
        return follow(given, 0);
    }

    Possible follow(Value given, int depth) {
        return project.ask(() -> followed(given, depth));
    }

    private Possible followed(Value given, int depth) {
        if (given.entry() != null) {
            return Possible.only(given);
        }
        Tree node = Syntax.bare(given.tree());
        if (node == null || project.isTooFar(depth)) {
            return Possible.UNKNOWN;
        }
        Value itself = given.with(node);
        if (Syntax.isThis(node)) {
            Value known = thisAt(node, given.scope());
            return known.tree() instanceof ClassTree
                    ? Possible.only(known)
                    : follow(known, depth + 1);
        }
        if (node instanceof ConditionalExpressionTree choice) {
            return either(
                    given, List.of(choice.getTrueExpression(), choice.getFalseExpression()), depth);
        }
        if (node instanceof SwitchExpressionTree choice) {
            return either(given, Syntax.resultsOf(choice), depth);
        }
        if (node instanceof AssignmentTree assigned) {
            return follow(given.with(assigned.getExpression()), depth + 1);
        }
        if (node instanceof ArrayAccessTree access) {
            return project.tables().oneOf(given.with(access.getExpression()), depth + 1);
        }
        if (node instanceof MethodInvocationTree call) {
            return followCall(call, itself, depth);
        }
        VariableElement variable = program().variable(node);
        return variable == null || variable.getConstantValue() != null
                ? Possible.only(itself)
                : followVariable(variable, itself, depth);
    }

    private Program program() {
        return project.program();
    }

    private Possible either(Value given, List<? extends ExpressionTree> parts, int depth) {
        Possible found = Possible.NOTHING;
        for (ExpressionTree part : parts) {
            found = found.and(follow(given.with(part), depth + 1));
        }
        return found.either();
    }

    // Variables

    private Possible followVariable(VariableElement variable, Value itself, int depth) {
        Value bound = Scope.lookup(itself.scope(), variable);
        if (bound != null) {
            return follow(bound, depth + 1);
        }
        if (variable.getKind() == ElementKind.FIELD) {
            return followField(variable, itself, depth);
        }
        Index.Parameter parameter = project.index().parameter(variable);
        if (parameter != null) {
            return given(parameter, depth);
        }
        return assignedTo(variable, itself, itself.scope(), depth);
    }

    private Possible assignedTo(VariableElement variable, Value itself, Scope scope, int depth) {
        List<Index.Assignment> assigned = project.index().assigned(variable);
        if (assigned.isEmpty()) {
            return Possible.only(itself);
        }
        Possible found = Possible.NOTHING;
        for (Index.Assignment each : assigned) {
            Value from = Value.of(each.from(), scope);
            found =
                    found.and(
                            each.isPart()
                                    ? project.tables().oneOf(from, depth + 1)
                                    : follow(from, depth + 1));
        }
        return assigned.size() == 1 ? found : new Possible(found.values(), false, found.open());
    }

    /** What the callers of a method give for one of its parameters. */
    private Possible given(Index.Parameter parameter, int depth) {
        List<Tree> callers = project.functions().callersOf(parameter.method());
        if (callers == null || callers.isEmpty() || parameter.isRest()) {
            return Possible.UNKNOWN;
        }
        Possible found = Possible.NOTHING;
        for (Tree call : callers) {
            Tree argument = Syntax.argument(call, parameter.place());
            found = found.and(follow(Value.of(argument, null), depth + 1));
        }
        return callers.size() == 1 ? found : new Possible(found.values(), false, found.open());
    }

    // Fields

    private Possible followField(VariableElement field, Value itself, int depth) {
        boolean isStatic = field.getModifiers().contains(Modifier.STATIC);
        if (!isStatic && isSetOnlyWhenMade(field)) {
            Possible owners = follow(receiver(itself.tree(), field, itself.scope()), depth + 1);
            Possible found = Possible.NOTHING;
            for (Value owner : owners.values()) {
                if (owner.tree() instanceof NewClassTree made) {
                    for (Value part : partsOf(made, owner, field, 0)) {
                        found = found.and(follow(part, depth + 1));
                    }
                }
            }
            if (!found.isEmpty() && !owners.open()) {
                return new Possible(found.values(), found.sure() && owners.sure(), found.open());
            }
        }
        return assignedTo(field, itself, null, depth);
    }

    private boolean isSetOnlyWhenMade(VariableElement field) {
        return project.index().assigned(field).stream()
                .allMatch(each -> each.place() instanceof VariableTree || isInConstructor(each));
    }

    private boolean isInConstructor(Index.Assignment each) {
        for (Tree parent : program().around(each.place())) {
            if (parent instanceof MethodTree method) {
                return method.getReturnType() == null;
            }
        }
        return false;
    }

    /** What {@code new Bank(url)} gives to a field. */
    private List<Value> partsOf(NewClassTree made, Value owner, VariableElement field, int depth) {
        ExecutableElement constructor = program().method(made);
        if (constructor == null || depth > Project.MAX_DEPTH) {
            return List.of();
        }
        return partsOf(made, constructor, owner, field, depth);
    }

    private List<Value> partsOf(
            Tree call,
            ExecutableElement constructor,
            Value owner,
            VariableElement field,
            int depth) {
        TypeElement type = Program.ownerOf(constructor);
        MethodTree code = program().methods().get(constructor);
        int component = componentOf(type, field);
        if (component >= 0 && Syntax.arguments(call).size() == type.getRecordComponents().size()) {
            return List.of(Value.of(Syntax.argument(call, component), owner.scope()));
        }
        List<Value> found = new ArrayList<>();
        if (code != null) {
            Scope inside = project.functions().bind(constructor, code, call, owner).scope();
            Syntax.walk(
                    code.getBody(),
                    node -> {
                        if (node instanceof AssignmentTree given
                                && field.equals(program().variable(given.getVariable()))) {
                            found.add(Value.of(given.getExpression(), inside));
                        }
                        if (node instanceof MethodInvocationTree other
                                && Syntax.isThis(other.getMethodSelect())
                                && program().method(other) != null) {
                            Value again = Value.of(other, inside);
                            found.addAll(
                                    partsOf(
                                            other,
                                            program().method(other),
                                            again,
                                            field,
                                            depth + 1));
                        }
                    });
        }
        if (found.isEmpty() && field.getEnclosingElement().equals(type)) {
            for (Index.Assignment each : project.index().assigned(field)) {
                if (each.place() instanceof VariableTree) {
                    found.add(Value.of(each.from(), Functions.thisIs(type, owner, null)));
                }
            }
        }
        return found;
    }

    /** The place of a field in a record, or -1. */
    private static int componentOf(TypeElement type, VariableElement field) {
        List<? extends Element> all = type.getRecordComponents();
        for (int place = 0; place < all.size(); place++) {
            if (all.get(place).getSimpleName().equals(field.getSimpleName())) {
                return place;
            }
        }
        return -1;
    }

    /** What a field or a method belongs to where it is used: what is before the dot, or this. */
    Value receiver(Tree node, Element member, Scope scope) {
        Tree select = node instanceof MethodInvocationTree call ? call.getMethodSelect() : node;
        if (select instanceof MemberSelectTree dotted && !Syntax.isThis(dotted.getExpression())) {
            return Value.of(dotted.getExpression(), scope);
        }
        TypeElement owner = Program.ownerOf(member);
        TypeElement around = program().classAround(node);
        while (around != null && owner != null && !program().isSubclass(around, owner)) {
            around = Program.ownerOf(around);
        }
        return around == null ? Value.UNKNOWN : thisOf(around, scope);
    }

    private Value thisAt(Tree node, Scope scope) {
        TypeElement type = Program.classOf(program().type(node));
        TypeElement around = type == null ? program().classAround(node) : type;
        return around == null ? Value.UNKNOWN : thisOf(around, scope);
    }

    private Value thisOf(TypeElement type, Scope scope) {
        Value known = Scope.lookupThis(scope, each -> program().isSubclass(each, type));
        return known == null ? Value.of(program().classes().get(type), scope) : known;
    }

    // Calls

    private Possible followCall(MethodInvocationTree call, Value itself, int depth) {
        ExecutableElement method = program().method(call);
        if (method == null) {
            return Possible.only(itself);
        }
        Possible found = project.tables().partOf(call, method, itself, depth + 1);
        if (found != null) {
            return found;
        }
        VariableElement component = componentRead(method);
        if (component != null) {
            Tree owner = Syntax.receiver(call);
            return owner == null
                    ? Possible.only(itself)
                    : followComponent(component, itself.with(owner), itself, depth);
        }
        Function made = project.functions().callee(call, itself.scope(), depth + 1);
        if (made == null) {
            return Possible.only(itself);
        }
        List<ExpressionTree> answers = Syntax.returned(made.node());
        if (answers.isEmpty() || answers.contains(null)) {
            return Possible.only(itself);
        }
        found = Possible.NOTHING;
        for (ExpressionTree answer : answers) {
            found = found.and(follow(Value.of(answer, made.scope()), depth + 1));
        }
        return found.either();
    }

    /** The field that {@code step.state()} of a record reads, when nobody wrote that method. */
    private VariableElement componentRead(ExecutableElement method) {
        TypeElement owner = Program.ownerOf(method);
        if (owner == null
                || !program().classes().containsKey(owner)
                || program().methods().containsKey(method)
                || !method.getParameters().isEmpty()) {
            return null;
        }
        return owner.getEnclosedElements().stream()
                .filter(each -> each.getKind() == ElementKind.FIELD)
                .filter(each -> each.getSimpleName().equals(method.getSimpleName()))
                .map(VariableElement.class::cast)
                .findFirst()
                .orElse(null);
    }

    private Possible followComponent(VariableElement field, Value owner, Value itself, int depth) {
        Possible owners = follow(owner, depth + 1);
        Possible found = Possible.NOTHING;
        for (Value each : owners.values()) {
            if (!(each.tree() instanceof NewClassTree made)) {
                return Possible.only(itself);
            }
            for (Value part : partsOf(made, each, field, 0)) {
                found = found.and(follow(part, depth + 1));
            }
        }
        return found.isEmpty() || owners.open()
                ? Possible.only(itself)
                : new Possible(found.values(), found.sure() && owners.sure(), found.open());
    }
}
