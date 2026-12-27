package com.ferricstore.check;

import com.sun.source.tree.BinaryTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import java.util.List;
import java.util.Locale;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.VariableElement;

/** Reads texts such as the names of states: constants, sums of them, and names of enums. */
final class Texts {
    private final Project project;

    Texts(Project project) {
        this.project = project;
    }

    /** The texts that an expression may be, or {@code null} when that cannot be read. */
    Names of(Value given) {
        return of(given, 0);
    }

    /** The text of an expression, when it can be only one. */
    String one(Value given) {
        Names found = of(given);
        return found == null ? null : found.one();
    }

    /** The texts of a list that is written out. */
    Names list(Value given) {
        List<Row> rows = given.isUnknown() ? null : project.tables().rows(given);
        if (rows == null) {
            return null;
        }
        return rows.isEmpty()
                ? new Names(List.of(), true)
                : Names.either(rows.stream().map(each -> of(each.value())).toList(), true);
    }

    /** Every text that a setting may have, or {@code null} when that cannot be read. */
    Names of(Setting setting) {
        if (setting.open() || setting.values().isEmpty()) {
            return null;
        }
        return Names.either(
                setting.values().stream().map(this::of).toList(), setting.values().size() == 1);
    }

    /** The only text that a setting can have, or {@code null}. */
    String one(Setting setting) {
        Names found = of(setting);
        return found == null ? null : found.one();
    }

    private Names of(Value given, int depth) {
        return project.ask(() -> read(given, depth));
    }

    private Names read(Value given, int depth) {
        if (given.isUnknown() || project.isTooFar(depth)) {
            return null;
        }
        Possible found = project.values().of(given);
        if (found.open() || found.values().isEmpty()) {
            return null;
        }
        return Names.either(
                found.values().stream().map(each -> written(each, depth + 1)).toList(),
                found.sure());
    }

    private Names written(Value value, int depth) {
        Tree node = value.tree();
        if (node instanceof LiteralTree literal && literal.getValue() != null) {
            return Names.only(String.valueOf(literal.getValue()));
        }
        if (node instanceof BinaryTree sum && node.getKind() == Tree.Kind.PLUS) {
            return Names.joined(
                    of(value.with(sum.getLeftOperand()), depth),
                    of(value.with(sum.getRightOperand()), depth));
        }
        if (node instanceof MethodInvocationTree call) {
            return called(call, value, depth);
        }
        VariableElement variable = node == null ? null : project.program().variable(node);
        return variable != null && variable.getConstantValue() != null
                ? Names.only(String.valueOf(variable.getConstantValue()))
                : null;
    }

    private Names called(MethodInvocationTree call, Value value, int depth) {
        ExecutableElement method = project.program().method(call);
        if (method == null) {
            return null;
        }
        String name = Program.nameOf(method);
        if ("java.lang.String.valueOf".equals(name)) {
            return textOrName(value.with(Syntax.argument(call, 0)), depth);
        }
        Value owner = project.values().receiver(call, method, value.scope());
        if ("java.lang.Enum.name".equals(name) || "java.lang.Enum.toString".equals(name)) {
            return constantsOf(owner);
        }
        Names before = name.startsWith("java.lang.String.") ? of(owner, depth) : null;
        if (before == null) {
            return null;
        }
        return switch (method.getSimpleName().toString()) {
            case "toLowerCase" -> before.map(text -> text.toLowerCase(Locale.ROOT));
            case "toUpperCase" -> before.map(text -> text.toUpperCase(Locale.ROOT));
            case "strip", "trim" -> before.map(String::strip);
            case "toString", "intern" -> before;
            case "concat" -> Names.joined(before, of(value.with(Syntax.argument(call, 0)), depth));
            case "replace" -> replaced(before, call, value);
            default -> null;
        };
    }

    private Names textOrName(Value given, int depth) {
        Names text = of(given, depth);
        return text == null ? constantsOf(given) : text;
    }

    private Names replaced(Names before, MethodInvocationTree call, Value value) {
        List<? extends ExpressionTree> given = call.getArguments();
        String old = one(value.with(given.get(0)));
        String next = one(value.with(given.get(1)));
        return old == null || next == null ? null : before.map(text -> text.replace(old, next));
    }

    /** The names of the constants of an enum that an expression may be. */
    private Names constantsOf(Value given) {
        Possible found = project.values().of(given);
        return found.open()
                ? null
                : Names.either(found.values().stream().map(this::constant).toList(), found.sure());
    }

    private Names constant(Value value) {
        // A constant is read as the "new" that the compiler makes for it.
        Tree node = value.tree();
        if (node instanceof NewClassTree made) {
            Tree parent = project.program().parent(made);
            node = parent instanceof VariableTree ? parent : null;
        }
        VariableElement variable = node == null ? null : project.program().variable(node);
        return variable != null && variable.getKind() == ElementKind.ENUM_CONSTANT
                ? Names.only(variable.getSimpleName().toString())
                : null;
    }
}
