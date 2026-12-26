package com.ferricstore.check;

import com.ferricstore.check.Databases.Event;
import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.CaseTree;
import com.sun.source.tree.CatchTree;
import com.sun.source.tree.ConditionalExpressionTree;
import com.sun.source.tree.DoWhileLoopTree;
import com.sun.source.tree.EnhancedForLoopTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.ForLoopTree;
import com.sun.source.tree.IfTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.SwitchExpressionTree;
import com.sun.source.tree.SwitchTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.TryTree;
import com.sun.source.tree.VariableTree;
import com.sun.source.tree.WhileLoopTree;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.VariableElement;

/**
 * Finds code that is safe when it runs again, so that it is not told to do what it does already: it
 * saves a key together with its change, and looks at that key first.
 */
final class Guards {
    private static final int MAX_CALLS = 25;

    /** Finds a look at the error that a second row gives, or no row. */
    private static final Pattern ABOUT_A_ROW =
            Pattern.compile(
                    "already.?exists|constraint|duplicate|empty.?result|integrity|no.?result|no.?such"
                            + "|unique|23505|1062",
                    Pattern.CASE_INSENSITIVE);

    private final Project project;
    private final Program program;
    private final Databases databases;
    private final Map<Tree, List<Event>> events = new HashMap<>();
    private final Map<Tree, List<Condition>> conditions = new HashMap<>();
    private final Map<Spot, Boolean> once = new HashMap<>();

    Guards(Project project) {
        this.project = project;
        program = project.program();
        databases = new Databases(project);
    }

    /**
     * Something that decides what runs in it, or after it.
     *
     * @param tests what it looks at
     */
    private record Condition(Tree node, List<Tree> tests, List<Side> sides) {}

    /** What runs when a condition went one way. */
    private record Side(long begin, long end, boolean leaves) {}

    /** A piece of code, and the table that it adds a row to. */
    private record Spot(Tree node, Tree root, String inserts) {}

    Databases databases() {
        return databases;
    }

    /** The way to a place in a function that was reached like before. */
    Way way(Tree node, Tree root, Way before) {
        return new Way(
                before.isInLoop() || isInLoop(node, root),
                before.isOnce() || isOnce(node, root, null),
                before.hasNote() || keepsNote(root));
    }

    // Loops

    private boolean isInLoop(Tree node, Tree root) {
        Tree inside = node;
        for (Tree around : program.around(node)) {
            if (inside.equals(root)) {
                return false;
            }
            if (inside.equals(bodyOf(around))
                    || inside instanceof LambdaExpressionTree && isForMany(around)) {
                return true;
            }
            inside = around;
        }
        return false;
    }

    private static Tree bodyOf(Tree loop) {
        if (loop instanceof ForLoopTree each) {
            return each.getStatement();
        }
        if (loop instanceof EnhancedForLoopTree each) {
            return each.getStatement();
        }
        if (loop instanceof WhileLoopTree each) {
            return each.getStatement();
        }
        return loop instanceof DoWhileLoopTree each ? each.getStatement() : null;
    }

    /** {@code items.forEach(...)}, and the methods of a stream. */
    private boolean isForMany(Tree call) {
        ExecutableElement method =
                call instanceof MethodInvocationTree ? program.method(call) : null;
        String name = method == null ? "" : Program.nameOf(method);
        return name.startsWith("java.util.stream.") || name.endsWith(".forEach");
    }

    /** Whether a function reserves an effect and looks at what the server decided. */
    private boolean keepsNote(Tree root) {
        boolean[] found = new boolean[2];
        Syntax.walk(
                root,
                node -> {
                    if (node instanceof MethodInvocationTree) {
                        String name = Sdk.nameOf(program.method(node));
                        found[0] = found[0] || "FerricStoreClient.effectReserve".equals(name);
                    }
                    found[1] =
                            found[1]
                                    || node instanceof LiteralTree text
                                            && "decision".equals(text.getValue());
                });
        return found[0] && found[1];
    }

    // Keys

    /**
     * Whether a place is reached only when a key is new, or a row is not there yet.
     *
     * @param inserts the table that the call at this place adds a row to, or {@code null}
     */
    boolean isOnce(Tree node, Tree root, String inserts) {
        Spot place = new Spot(node, root, inserts);
        Boolean found = once.get(place);
        if (found == null) {
            found = findOnce(node, root, inserts);
            once.put(place, found);
        }
        return found;
    }

    private boolean findOnce(Tree node, Tree root, String inserts) {
        Set<String> added = new HashSet<>();
        added.add(inserts);
        List<Event> all = eventsIn(root, 0);
        all.stream()
                .filter(each -> each.does() != Event.Does.LOOKS)
                .forEach(each -> added.add(each.table()));
        for (Event each : all) {
            boolean isItself = each.call().equals(node);
            if (isItself && inserts != null && each.does() == Event.Does.INSERTS) {
                // Whoever looks for the error of a second row expects it.
                if (!attemptsOf(root, each.call()).isEmpty()) {
                    return true;
                }
            } else if (!isItself
                    && added.contains(each.table())
                    && about(root, each).stream().anyMatch(one -> dependsOn(node, one))) {
                return true;
            }
        }
        return false;
    }

    /** What a function does with tables, also through others. */
    private List<Event> eventsIn(Tree root, int depth) {
        List<Event> known = events.get(root);
        if (known != null) {
            return known;
        }
        events.put(root, List.of()); // The answer while it is looked for: it may call itself.
        Set<Event> found = new LinkedHashSet<>();
        Syntax.walk(
                root,
                node -> {
                    if (node instanceof MethodInvocationTree call) {
                        found.addAll(databases.eventsOf(call));
                        Function made =
                                depth < MAX_CALLS
                                        ? project.functions().callee(call, null, 0)
                                        : null;
                        if (made != null) {
                            eventsIn(made.node(), depth + 1).stream()
                                    .map(each -> through(call, made.node(), each))
                                    .forEach(found::add);
                        }
                    }
                });
        List<Event> all = List.copyOf(found);
        events.put(root, all);
        return all;
    }

    /** What a method does is done by the call of it. */
    private Event through(Tree call, Tree method, Event inside) {
        // A method that catches the error of a second row can say that the row was there.
        boolean tells =
                inside.does() == Event.Does.INSERTS && !attemptsOf(method, inside.call()).isEmpty();
        return new Event(tells ? Event.Does.SAVES : inside.does(), inside.table(), call);
    }

    /**
     * The conditions on what a statement answered, or on something that is made of it, and what
     * catches its error.
     */
    private List<Condition> about(Tree root, Event event) {
        List<Condition> found = new ArrayList<>(attemptsOf(root, event.call()));
        if (event.does() == Event.Does.INSERTS) {
            return found; // Only its error says that the row was there.
        }
        Set<VariableElement> answers = answersOf(root, event.call());
        conditionsIn(root).stream()
                .filter(
                        each ->
                                each.tests().stream()
                                        .anyMatch(test -> speaksOf(test, event.call(), answers)))
                .forEach(found::add);
        return found;
    }

    /** The variables that hold what a call answered, or something that is made of it. */
    private Set<VariableElement> answersOf(Tree root, Tree call) {
        Set<VariableElement> answers = new HashSet<>();
        boolean[] isNew = {true};
        while (isNew[0]) {
            isNew[0] = false;
            Syntax.walk(
                    root,
                    node -> {
                        Tree from = Syntax.given(node);
                        if (from != null && speaksOf(from, call, answers)) {
                            Tree target =
                                    node instanceof AssignmentTree given
                                            ? given.getVariable()
                                            : node;
                            VariableElement variable = program.variable(target);
                            isNew[0] |= variable != null && answers.add(variable);
                        }
                    });
        }
        return answers;
    }

    private boolean speaksOf(Tree code, Tree call, Set<VariableElement> answers) {
        boolean[] found = {false};
        Syntax.walk(
                code,
                part -> {
                    boolean isAnswer =
                            !(part instanceof VariableTree)
                                    && answers.contains(program.variable(part));
                    found[0] = found[0] || part.equals(call) || isAnswer;
                });
        return found[0];
    }

    /** Each {@code try} around a call that catches the error of a row that is there. */
    private List<Condition> attemptsOf(Tree root, Tree call) {
        List<Condition> found = new ArrayList<>();
        Tree inside = call;
        for (Tree around : program.around(call)) {
            if (around instanceof TryTree attempt && inside.equals(attempt.getBlock())) {
                for (CatchTree each : attempt.getCatches()) {
                    if (ABOUT_A_ROW.matcher(each.toString()).find()) {
                        found.add(expected(call, attempt, each));
                    }
                }
            }
            if (around.equals(root)) {
                break;
            }
            inside = around;
        }
        return found;
    }

    /** The row was there in the {@code catch}, and it was new in the rest of the {@code try}. */
    private Condition expected(Tree call, TryTree attempt, CatchTree caught) {
        Side rest = new Side(program.end(call), program.end(attempt.getBlock()), false);
        return new Condition(attempt, List.of(), List.of(side(caught.getBlock()), rest));
    }

    private List<Condition> conditionsIn(Tree root) {
        return conditions.computeIfAbsent(
                root,
                key -> {
                    List<Condition> found = new ArrayList<>();
                    Syntax.walk(
                            root,
                            node -> {
                                Condition one = condition(node);
                                if (one != null) {
                                    found.add(one);
                                }
                            });
                    return found;
                });
    }

    private Condition condition(Tree node) {
        if (node instanceof IfTree one) {
            List<Side> sides = new ArrayList<>(List.of(side(one.getThenStatement())));
            if (one.getElseStatement() != null) {
                sides.add(side(one.getElseStatement()));
            }
            return new Condition(node, List.of(one.getCondition()), sides);
        }
        if (node instanceof ConditionalExpressionTree one) {
            return new Condition(
                    node,
                    List.of(one.getCondition()),
                    List.of(side(one.getTrueExpression()), side(one.getFalseExpression())));
        }
        if (node instanceof SwitchTree one) {
            return choice(node, one.getExpression(), one.getCases());
        }
        return node instanceof SwitchExpressionTree one
                ? choice(node, one.getExpression(), one.getCases())
                : null;
    }

    private Condition choice(Tree node, ExpressionTree on, List<? extends CaseTree> cases) {
        return new Condition(node, List.of(on), cases.stream().map(this::side).toList());
    }

    private Side side(Tree node) {
        Tree last = node;
        if (node instanceof CaseTree one) {
            last = one.getBody();
            if (one.getStatements() != null && !one.getStatements().isEmpty()) {
                last = one.getStatements().get(one.getStatements().size() - 1);
            }
        }
        return new Side(program.begin(node), program.end(node), Syntax.leaves(last));
    }

    /** Whether a place is on one side of a condition, or after one that leaves. */
    private boolean dependsOn(Tree node, Condition on) {
        long begin = program.begin(node);
        long end = program.end(node);
        if (on.sides().stream().anyMatch(each -> each.begin() <= begin && end <= each.end())) {
            return true;
        }
        if (on.sides().stream().noneMatch(Side::leaves) || program.end(on.node()) > begin) {
            return false;
        }
        for (Tree around : program.around(on.node())) {
            if (program.begin(around) <= begin && end <= program.end(around)) {
                return !(around instanceof IfTree || around instanceof NewClassTree);
            }
            // "if (isOld) { if (isDone) { return done; } return other; }" leaves as a whole.
            if (around instanceof IfTree outer && !Syntax.leaves(outer.getThenStatement())) {
                return false;
            }
        }
        return false;
    }
}
