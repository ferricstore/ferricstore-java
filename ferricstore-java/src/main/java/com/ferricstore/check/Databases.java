package com.ferricstore.check;

import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.Tree;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.AnnotationValue;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;

/** Finds the SQL that a call runs, and the calls that look for a row or add one without SQL. */
final class Databases {
    /** Methods of JDBC, Spring, JPA, JDBI, R2DBC and jOOQ that take a statement, by their names. */
    private static final Set<String> RUNS_SQL =
            Set.of(
                    "addBatch",
                    "batchUpdate",
                    "createMutationQuery",
                    "createNativeMutationQuery",
                    "createNativeQuery",
                    "createQuery",
                    "createStatement",
                    "createUpdate",
                    "execute",
                    "executeLargeUpdate",
                    "executeQuery",
                    "executeUpdate",
                    "fetch",
                    "prepareBatch",
                    "prepareCall",
                    "prepareStatement",
                    "preparedQuery",
                    "query",
                    "queryForList",
                    "queryForMap",
                    "queryForObject",
                    "queryForRowSet",
                    "queryForStream",
                    "resultQuery",
                    "select",
                    "sql",
                    "update");

    /** Annotations of Spring Data, JDBI and MyBatis that hold the statement of a method. */
    private static final Set<String> HOLDS_SQL =
            Set.of(
                    "Delete",
                    "Insert",
                    "NativeQuery",
                    "Query",
                    "Select",
                    "SqlBatch",
                    "SqlQuery",
                    "SqlUpdate",
                    "Update");

    private static final String STRING = "java.lang.String";

    private final Project project;

    Databases(Project project) {
        this.project = project;
    }

    /** The statements that a call runs, when their text is in the code. */
    List<Statement> statementsOf(Tree call, Scope around) {
        ExecutableElement method = project.program().method(call);
        if (method == null) {
            return List.of();
        }
        List<Statement> found =
                method.getAnnotationMirrors().stream()
                        .filter(each -> HOLDS_SQL.contains(nameOf(each)))
                        .flatMap(Databases::textsIn)
                        .flatMap(each -> Sql.statementsIn(each).stream())
                        .toList();
        if (found.isEmpty() && RUNS_SQL.contains(method.getSimpleName().toString())) {
            for (ExpressionTree argument : Syntax.arguments(call)) {
                TypeElement type = project.program().classOf(argument);
                if (type != null && type.getQualifiedName().contentEquals(STRING)) {
                    Names texts = project.texts().of(Value.of(argument, around));
                    return texts == null
                            ? List.of()
                            : texts.texts().stream()
                                    .flatMap(each -> Sql.statementsIn(each).stream())
                                    .toList();
                }
            }
        }
        return found;
    }

    private static String nameOf(AnnotationMirror annotation) {
        return annotation.getAnnotationType().asElement().getSimpleName().toString();
    }

    /** A list of texts, as MyBatis takes it, is one statement. */
    private static Stream<String> textsIn(AnnotationMirror annotation) {
        return annotation.getElementValues().values().stream()
                .map(AnnotationValue::getValue)
                .map(
                        each ->
                                each instanceof List<?> parts
                                        ? parts.stream()
                                                .map(part -> ((AnnotationValue) part).getValue())
                                                .map(String::valueOf)
                                                .collect(Collectors.joining(" "))
                                        : each)
                .filter(String.class::isInstance)
                .map(String.class::cast);
    }

    // Repositories and the EntityManager have no SQL in the code.

    /** What a call does to a table: it saves a key, adds a row, or looks. */
    record Event(Does does, String table, Tree call) {
        enum Does {
            /** Adds a row unless it is there, and tells which. */
            SAVES,
            /** Adds a row, or fails when a unique one is there. */
            INSERTS,
            LOOKS
        }
    }

    List<Event> eventsOf(Tree call) {
        List<Event> found = new ArrayList<>();
        for (Statement each : statementsOf(call, null)) {
            if ("select".equals(each.verb())) {
                found.add(new Event(Event.Does.LOOKS, each.table(), call));
            } else if ("insert".equals(each.verb())) {
                Event.Does does = each.savesAKey() ? Event.Does.SAVES : Event.Does.INSERTS;
                found.add(new Event(does, each.table(), call));
            }
        }
        Event other = found.isEmpty() ? withoutSql(call) : null;
        return other == null ? found : List.of(other);
    }

    private Event withoutSql(Tree call) {
        ExecutableElement method = project.program().method(call);
        Tree owner = Syntax.receiver(call);
        TypeElement type = owner == null ? null : project.program().classOf(owner);
        if (method == null || type == null) {
            return null;
        }
        String name = method.getSimpleName().toString().toLowerCase(Locale.ROOT);
        String table = isRepository(type) ? type.getQualifiedName().toString() : null;
        Tree argument = Syntax.argument(call, 0);
        if (argument != null && isEntityManager(type)) {
            // "find(Done.class, key)" and "persist(new Done(key))" are about the same table.
            String entity = String.valueOf(project.program().type(argument));
            table = entity.replaceAll("^java\\.lang\\.Class<(.*)>$", "$1");
        }
        if (table == null) {
            return null;
        }
        if (name.startsWith("exists") || name.startsWith("find") || name.startsWith("count")) {
            return new Event(Event.Does.LOOKS, table, call);
        }
        boolean isAdded =
                name.startsWith("save") || name.startsWith("insert") || name.startsWith("persist");
        return isAdded ? new Event(Event.Does.INSERTS, table, call) : null;
    }

    private static boolean isEntityManager(TypeElement type) {
        return Set.of("EntityManager", "Session").contains(type.getSimpleName().toString());
    }

    /** Whether a type is a repository of Spring Data, also through its own interfaces. */
    private boolean isRepository(TypeElement type) {
        TypeElement base =
                project.program()
                        .elements()
                        .getTypeElement("org.springframework.data.repository.Repository");
        return base != null && project.program().isSubclass(type, base);
    }
}
