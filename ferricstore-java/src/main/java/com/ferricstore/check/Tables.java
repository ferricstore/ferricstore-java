package com.ferricstore.check;

import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.NewArrayTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;

/** Reads lists and maps that are written out in the code, such as {@code Map.of("a", first)}. */
final class Tables {
    private static final String MAP = "java.util.Map";
    private static final String ENTRY = "java.util.Map.Entry";

    /** Functions that make a list of what they get. */
    private static final Set<String> LISTS =
            Set.of(
                    "java.util.List.of",
                    "java.util.Set.of",
                    "java.util.Arrays.asList",
                    "java.util.stream.Stream.of",
                    "java.util.EnumSet.of",
                    "java.util.Collections.singletonList",
                    "java.util.Collections.singleton");

    /** Functions that give back the table that they get. */
    private static final Set<String> COPIES =
            Set.of(
                    "java.util.List.copyOf",
                    "java.util.Set.copyOf",
                    "java.util.Map.copyOf",
                    "java.util.Arrays.stream",
                    "java.util.Collections.unmodifiableList",
                    "java.util.Collections.unmodifiableSet",
                    "java.util.Collections.unmodifiableMap");

    /** Methods that give back the list that they are called on, or something with its entries. */
    private static final Set<String> SAME = Set.of("stream", "toList", "sequential", "iterator");

    /** Methods that change nothing in a table. */
    private static final Set<String> READS =
            Set.of(
                    "contains",
                    "containsKey",
                    "containsValue",
                    "entrySet",
                    "equals",
                    "forEach",
                    "get",
                    "getFirst",
                    "getLast",
                    "getOrDefault",
                    "hashCode",
                    "isEmpty",
                    "iterator",
                    "keySet",
                    "size",
                    "stream",
                    "toArray",
                    "toString",
                    "values");

    private final Project project;

    Tables(Project project) {
        this.project = project;
    }

    private Program program() {
        return project.program();
    }

    /** One value of a table, and nobody knows which. */
    Possible oneOf(Value table, int depth) {
        List<Row> rows = rows(table, depth);
        return rows == null ? Possible.UNKNOWN : either(rows.stream().map(Row::value), depth);
    }

    private Possible either(Stream<Value> values, int depth) {
        return values.map(each -> project.values().follow(each, depth + 1))
                .reduce(Possible.NOTHING, Possible::and)
                .either();
    }

    /** What {@code table.get(key)} and {@code entry.getValue()} give; {@code null} for others. */
    Possible partOf(MethodInvocationTree call, ExecutableElement method, Value itself, int depth) {
        Tree receiver = Syntax.receiver(call);
        TypeElement type = Program.ownerOf(method);
        if (receiver == null || type == null || depth > Project.MAX_DEPTH) {
            return null;
        }
        String name = method.getSimpleName().toString();
        Value owner = itself.with(receiver);
        if (type.getQualifiedName().contentEquals(ENTRY)) {
            boolean isKey = "getKey".equals(name);
            return isKey || "getValue".equals(name) ? partOfEntry(owner, isKey, depth) : null;
        }
        if (!isTable(type)
                || !Set.of("get", "getOrDefault", "getFirst", "getLast").contains(name)) {
            return null;
        }
        List<Row> rows = rows(owner, depth);
        if (rows == null) {
            return null;
        }
        Stream<Value> values = rows.stream().map(Row::value);
        return either(
                "getOrDefault".equals(name)
                        ? Stream.concat(values, Stream.of(itself.with(Syntax.argument(call, 1))))
                        : values,
                depth);
    }

    private Possible partOfEntry(Value owner, boolean isKey, int depth) {
        Possible entries = project.values().follow(owner, depth + 1);
        List<Row> rows = entries.values().stream().map(this::entry).toList();
        if (entries.open() || rows.isEmpty() || rows.contains(null)) {
            return null;
        }
        return either(rows.stream().map(each -> isKey ? each.key() : each.value()), depth);
    }

    /** {@code Map.entry(key, value)}, or an entry of a map. */
    private Row entry(Value given) {
        if (given.entry() != null) {
            return given.entry();
        }
        ExecutableElement method = given.tree() == null ? null : program().method(given.tree());
        return method != null && "java.util.Map.entry".equals(Program.nameOf(method))
                ? row(given, given.tree(), 0)
                : null;
    }

    private static Row row(Value around, Tree call, int place) {
        return new Row(
                around.with(Syntax.argument(call, place)),
                around.with(Syntax.argument(call, place + 1)));
    }

    /** Every entry of a table. {@code null} when it cannot be read as a whole. */
    List<Row> rows(Value table) {
        return rows(table, 0);
    }

    private List<Row> rows(Value table, int depth) {
        Possible tables = project.values().follow(table, depth + 1);
        if (tables.open() || depth > Project.MAX_DEPTH) {
            return null;
        }
        List<Row> found = new ArrayList<>();
        for (Value each : tables.values()) {
            List<Row> part = written(each, depth);
            if (part == null) {
                return null;
            }
            found.addAll(part);
        }
        return found;
    }

    private List<Row> written(Value table, int depth) {
        Tree node = table.tree();
        if (node instanceof NewArrayTree array) {
            return array.getInitializers() == null ? null : list(table, array.getInitializers());
        }
        ExecutableElement method = node == null ? null : program().method(node);
        if (method == null) {
            return null;
        }
        if (node instanceof NewClassTree) {
            return isTable(Program.ownerOf(method)) ? changed(table, depth) : null;
        }
        String name = Program.nameOf(method);
        List<? extends ExpressionTree> given = Syntax.arguments(node);
        if (LISTS.contains(name)) {
            return list(table, given);
        }
        if ("java.util.Map.of".equals(name) || "java.util.Collections.singletonMap".equals(name)) {
            List<Row> found = new ArrayList<>();
            for (int place = 0; place + 1 < given.size(); place += 2) {
                found.add(row(table, node, place));
            }
            return found;
        }
        if ("java.util.Map.ofEntries".equals(name)) {
            List<Row> found = given.stream().map(each -> entry(table.with(each))).toList();
            return found.contains(null) ? null : found;
        }
        if (COPIES.contains(name)) {
            return rows(table.with(given.get(0)), depth + 1);
        }
        return partial(table, method, depth);
    }

    private static List<Row> list(Value around, List<? extends ExpressionTree> values) {
        return values.stream().map(each -> new Row(null, around.with(each))).toList();
    }

    /** {@code map.keySet()}, {@code list.stream()} and the {@code values()} of an enum. */
    private List<Row> partial(Value table, ExecutableElement method, int depth) {
        TypeElement type = Program.ownerOf(method);
        String name = method.getSimpleName().toString();
        if (type != null && type.getKind() == ElementKind.ENUM && "values".equals(name)) {
            return constantsOf(type);
        }
        Tree receiver = Syntax.receiver(table.tree());
        if (receiver == null || type == null) {
            return null;
        }
        boolean isMap = type.getQualifiedName().contentEquals(MAP);
        if (!isMap && SAME.contains(name)) {
            return rows(table.with(receiver), depth + 1);
        }
        if (!isMap || !Set.of("entrySet", "keySet", "values").contains(name)) {
            return null;
        }
        List<Row> rows = rows(table.with(receiver), depth + 1);
        return rows == null
                ? null
                : rows.stream().map(each -> new Row(null, partOf(each, name))).toList();
    }

    private static Value partOf(Row row, String name) {
        return switch (name) {
            case "keySet" -> row.key();
            case "values" -> row.value();
            default -> Value.of(row);
        };
    }

    private List<Row> constantsOf(TypeElement type) {
        List<Row> found = new ArrayList<>();
        for (Element each : type.getEnclosedElements()) {
            if (each.getKind() == ElementKind.ENUM_CONSTANT) {
                List<Index.Assignment> made = project.index().assigned((VariableElement) each);
                if (made.isEmpty()) {
                    return null;
                }
                found.add(new Row(null, Value.of(made.get(0).from(), null)));
            }
        }
        return found;
    }

    private static boolean isTable(TypeElement type) {
        return type != null && type.getQualifiedName().toString().startsWith("java.util.");
    }

    /** A table that begins empty, or as a copy, and that later lines add to. */
    private List<Row> changed(Value table, int depth) {
        List<? extends ExpressionTree> given = Syntax.arguments(table.tree());
        List<Row> found = new ArrayList<>();
        if (given.size() == 1 && isTable(program().classOf(given.get(0)))) {
            List<Row> before = rows(table.with(given.get(0)), depth + 1);
            if (before == null) {
                return null;
            }
            found.addAll(before);
        }
        VariableElement holder = holderOf(table.tree());
        if (holder == null) {
            return found;
        }
        if (!project.index().receivers(holder).stream().allMatch(this::onlyReads)) {
            return null;
        }
        for (MethodInvocationTree call : project.index().uses(holder)) {
            List<Row> added = added(table, call, depth);
            if (added == null) {
                return null;
            }
            found.addAll(added);
        }
        return found;
    }

    private List<Row> added(Value table, MethodInvocationTree call, int depth) {
        String name = program().method(call) == null ? "" : name(call);
        return switch (name) {
            case "put", "putIfAbsent" -> List.of(row(table, call, 0));
            case "add", "addLast" ->
                    call.getArguments().size() == 1 ? list(table, call.getArguments()) : null;
            case "addAll", "putAll" ->
                    call.getArguments().size() == 1
                            ? rows(table.with(call.getArguments().get(0)), depth + 1)
                            : null;
            default -> READS.contains(name) ? List.of() : null;
        };
    }

    private String name(MethodInvocationTree call) {
        return program().method(call).getSimpleName().toString();
    }

    private boolean onlyReads(Tree call) {
        ExecutableElement method = program().method(call);
        return method != null && COPIES.contains(Program.nameOf(method));
    }

    /** The variable that gets what is made here. */
    private VariableElement holderOf(Tree node) {
        Tree parent = program().parent(node);
        if (parent instanceof VariableTree declared) {
            return program().variable(declared);
        }
        return parent instanceof AssignmentTree given
                ? program().variable(given.getVariable())
                : null;
    }
}
