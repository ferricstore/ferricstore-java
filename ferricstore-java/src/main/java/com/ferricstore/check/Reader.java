package com.ferricstore.check;

import com.ferricstore.check.Reading.By;
import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.BinaryTree;
import com.sun.source.tree.BlockTree;
import com.sun.source.tree.BreakTree;
import com.sun.source.tree.CaseTree;
import com.sun.source.tree.CatchTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.ConditionalExpressionTree;
import com.sun.source.tree.ContinueTree;
import com.sun.source.tree.DoWhileLoopTree;
import com.sun.source.tree.EnhancedForLoopTree;
import com.sun.source.tree.ExpressionStatementTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.ForLoopTree;
import com.sun.source.tree.IfTree;
import com.sun.source.tree.LabeledStatementTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.MemberReferenceTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.ReturnTree;
import com.sun.source.tree.StatementTree;
import com.sun.source.tree.SwitchExpressionTree;
import com.sun.source.tree.SwitchTree;
import com.sun.source.tree.SynchronizedTree;
import com.sun.source.tree.ThrowTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.TryTree;
import com.sun.source.tree.UnaryTree;
import com.sun.source.tree.VariableTree;
import com.sun.source.tree.WhileLoopTree;
import com.sun.source.tree.YieldTree;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;

/**
 * Follows the code of a handler, line by line, and notes what it does with its Flow. It takes both
 * sides of every condition, because nobody can say here which one will count.
 */
final class Reader {
    /** How many functions that call each other are followed. */
    private static final int MAX_CALLS = 25;

    /** How many functions are followed for one handler. */
    private static final int MAX_FUNCTIONS = 10_000;

    /**
     * Methods of the context that move the Flow at once: where the state is among what they get.
     */
    private static final Map<String, Integer> MOVES =
            Map.of(
                    "WorkflowContext.step", 2,
                    "WorkflowContext.stepAsync", 2,
                    "WorkflowContext.advance", 0,
                    "WorkflowContext.advanceAsync", 0);

    /** Methods of the client that move or end a Flow. */
    private static final Set<String> BY_HAND =
            Set.of(
                    "advance",
                    "advanceAsync",
                    "cancel",
                    "cancelMany",
                    "complete",
                    "completeAndClaim",
                    "completeAndClaimAsync",
                    "completeMany",
                    "continueStep",
                    "fail",
                    "failMany",
                    "release",
                    "releaseMany",
                    "retry",
                    "retryMany",
                    "rewind",
                    "runMany",
                    "spawnChildren",
                    "step",
                    "stepAsync",
                    "stepContinue",
                    "transition",
                    "transitionMany");

    /** Methods of other libraries that surely call the function they get, before they are done. */
    private static final Set<String> CALLS_IT =
            Set.of(
                    "call",
                    "execute",
                    "handle",
                    "handleAsync",
                    "inTransaction",
                    "invoke",
                    "runAsync",
                    "submit",
                    "supplyAsync",
                    "thenAccept",
                    "thenApply",
                    "thenApplyAsync",
                    "thenCombine",
                    "thenCompose",
                    "thenComposeAsync",
                    "thenRun",
                    "whenComplete",
                    "whenCompleteAsync");

    /** Methods whose answer is what the function gives, and not what they were called on. */
    private static final Set<String> REPLACES =
            Set.of(
                    "flatMap",
                    "handle",
                    "handleAsync",
                    "map",
                    "thenApply",
                    "thenApplyAsync",
                    "thenCombine",
                    "thenCompose",
                    "thenComposeAsync");

    private static final List<Decision> PLAIN = List.of();

    private final Project project;
    private final Program program;
    private final Decisions decisions;
    private final Guards guards;
    private final Reading reading = new Reading();
    private final Map<Key, Followed> known = new HashMap<>();
    private final Deque<Key> active = new ArrayDeque<>();
    private int followed;

    /** The active functions that something in them comes back to. */
    private final Set<Key> comesBack = new HashSet<>();

    /** The functions without an end that wait for one of those. */
    private final List<Key> open = new ArrayList<>();

    private final Map<Value, Object> summaries = new HashMap<>();

    private Reader(Project project, Guards guards) {
        this.project = project;
        this.guards = guards;
        program = project.program();
        decisions = new Decisions(project);
    }

    /** Follows every handler of a workflow. */
    static Reading read(Project project, Workflow workflow, Guards guards) {
        Reader reader = new Reader(project, guards);
        workflow.handlers().forEach(reader::handler);
        return reader.reading;
    }

    /** One way to the end of a function or of an expression. */
    private record Result(Point point, List<Decision> decisions) {}

    /**
     * What following a function brought.
     *
     * @param returns each way to its end
     * @param failed where the Flow may be when it throws; {@code null} when that never happens
     */
    private record Followed(List<Result> returns, Point failed) {}

    /** Tells calls apart that may lead somewhere else. */
    private record Key(
            Tree node, Tree root, Point start, Way way, List<Map<Element, Object>> given) {}

    /** The loops, switches and labels around a line. */
    private record Jump(String label, boolean isLoop, List<Point> breaks, List<Point> continues) {
        static Jump of(String label, boolean isLoop) {
            return new Jump(label, isLoop, new ArrayList<>(), new ArrayList<>());
        }
    }

    /** One function that is being followed. */
    private static final class Frame {
        private final Function function;
        private final Tree root;
        private final Way way;
        private final List<Result> returns = new ArrayList<>();
        private final Deque<Jump> jumps = new ArrayDeque<>();
        private final Deque<List<Result>> yields = new ArrayDeque<>();

        /** For the function and each {@code try} around the line: where its code may throw. */
        private final Deque<List<Point>> attempts = new ArrayDeque<>();

        Frame(Function function, Tree root, Way way) {
            this.function = function;
            this.root = root;
            this.way = way;
        }

        Scope scope() {
            return function.scope();
        }

        void mayFail(Point point) {
            if (point != null) {
                attempts.forEach(each -> each.add(point.alone()));
            }
        }
    }

    // What becomes of the Flow

    private void handler(String state, Handler handler) {
        if (handler.run() == null) {
            reading.addUnread(state, handler.place());
            return;
        }
        Function run = handler.run();
        for (Result end : follow(run, Point.in(state), Way.STRAIGHT, run.node()).returns()) {
            for (String from : end.point().states()) {
                end.decisions().forEach(each -> settle(from, each, handler));
            }
        }
    }

    private void settle(String state, Decision decision, Handler handler) {
        Place place = program.place(decision.node());
        switch (decision.kind()) {
            case TRANSITION -> goes(List.of(state), decision.targets(), By.TRANSITION, decision);
            case CHILDREN -> {
                goes(List.of(state), decision.targets(), By.WAIT, decision);
                if (decision.targets() != null) {
                    List<String> waiting = decision.targets().texts();
                    for (Names after : decision.after().values()) {
                        goes(
                                after == null ? List.of(state) : waiting,
                                after,
                                By.CHILDREN,
                                decision);
                    }
                }
            }
            case UNREAD -> reading.addUnread(state, place);
            case NOTHING -> {
                boolean isStage = handler.isAsync() && isAnswerOf(decision, handler);
                reading.addEmpty(
                        new Reading.Empty(
                                new Reading.At(state, place), decision.isWritten(), isStage));
                // The worker fails the Flow. It tries again when there is no stage at all.
                reading.addEnd(state, isStage ? Decision.Kind.RETRY : Decision.Kind.FAILED);
            }
            default -> reading.addEnd(state, decision.kind());
        }
    }

    /** Whether {@code null} is what the handler itself returns, and not something in a stage. */
    private boolean isAnswerOf(Decision nothing, Handler handler) {
        return Syntax.returned(handler.run().node()).stream()
                .anyMatch(each -> each != null && nothing.node().equals(Syntax.bare(each)));
    }

    private void goes(List<String> sources, Names targets, By by, Decision decision) {
        Place place = program.place(decision.node());
        if (targets == null) {
            reading.addComputed(sources, place);
        } else {
            reading.addEdges(sources, targets, by, place, decision.waits());
        }
    }

    // Functions

    /** Follows a function, and tells where it ends and with what. */
    private Followed follow(Function run, Point start, Way way, Tree root) {
        Key key = new Key(run.node(), root, start, way, summary(run.scope()));
        Followed found = known.get(key);
        if (found != null) {
            return found;
        }
        boolean isDeep = active.size() > MAX_CALLS;
        Key begin = active.contains(key) ? key : isDeep ? around() : null;
        if (begin != null) {
            comesBack.add(begin);
            return new Followed(List.of(), null); // It calls itself: that adds nothing new.
        }
        followed = active.isEmpty() ? 1 : followed + 1;
        if (isDeep || followed > MAX_FUNCTIONS) {
            // One place for all that is too deep, so that it is no new way each time.
            return new Followed(
                    List.of(new Result(start, unread(run, active.getLast().node()))), null);
        }
        active.push(key);
        Frame frame = new Frame(run, root, way);
        List<Point> failures = new ArrayList<>();
        frame.attempts.push(failures);
        Tree body = Syntax.bodyOf(run.node());
        if (body instanceof ExpressionTree answer) {
            frame.returns.addAll(answers(answer, start, frame));
        } else {
            Point end = statement((StatementTree) body, start, frame, null);
            if (end != null) {
                frame.returns.add(new Result(end, PLAIN));
            }
        }
        active.pop();
        boolean isAround = comesBack.remove(key);
        if (!comesBack.isEmpty() && frame.returns.isEmpty()) {
            // It comes back to a function around it, and only that one can tell. Until then it is
            // known to have no end, so that it is followed once.
            open.add(key);
        } else if (comesBack.isEmpty()) {
            open.forEach(known::remove);
            open.clear();
            if (frame.returns.isEmpty() && isAround) {
                // No code runs in a circle for ever: there is another one, which is not in the
                // project.
                frame.returns.add(new Result(start, unread(run, run.node())));
            }
        }
        found =
                new Followed(
                        frame.returns.stream().distinct().toList(),
                        Point.join(failures.stream().distinct().toList()));
        known.put(key, found);
        return found;
    }

    /** The first call of a function that calls itself with something else each time, or null. */
    private Key around() {
        Map<Tree, Integer> times = new HashMap<>();
        for (Key each : active) {
            times.merge(each.node(), 1, Integer::sum);
        }
        Key first = null;
        for (Key each : active) {
            first = times.get(each.node()) > 2 ? each : first;
        }
        return first;
    }

    /** What is known of the answer of a function that is not followed, and where that is told. */
    private List<Decision> unread(Function run, Tree place) {
        TypeMirror answer =
                program.element(run.node()) instanceof ExecutableElement method
                        ? method.getReturnType()
                        : program.type(run.node());
        return Sdk.isOutcome(answer) ? List.of(Decision.of(Decision.Kind.UNREAD, place)) : PLAIN;
    }

    /** What the parameters around a function stand for, as far as that can change where it goes. */
    private List<Map<Element, Object>> summary(Scope scope) {
        List<Map<Element, Object>> found = new ArrayList<>();
        for (Scope each = scope; each != null; each = each.outer()) {
            found.add(summary(each.given()));
        }
        return found;
    }

    private Map<Element, Object> summary(Map<Element, Value> given) {
        Map<Element, Object> values = new HashMap<>();
        given.forEach(
                (name, value) ->
                        values.put(name, summaries.computeIfAbsent(value, this::summaryOf)));
        return values;
    }

    private Object summaryOf(Value value) {
        if (value.isUnknown()) {
            return List.of();
        }
        Names texts = project.texts().of(value);
        return texts != null
                ? texts
                : project.values().of(value).values().stream()
                        .map(each -> each.tree() == null ? each.entry() : each.tree())
                        .distinct()
                        .toList();
    }

    /** Follows a function of the project that is called here. */
    private List<Result> own(
            Function run, Tree call, Point here, List<List<Decision>> given, Frame frame) {
        boolean isInside =
                run.node() instanceof LambdaExpressionTree && program.isIn(run.node(), frame.root);
        Point start = isInside ? here : here.alone();
        List<? extends VariableTree> parameters = Syntax.parametersOf(run.node());
        for (int place = 0; place < Math.min(parameters.size(), given.size()); place++) {
            Element name = program.element(parameters.get(place));
            if (name != null && Sdk.isOutcome(name.asType()) && !given.get(place).isEmpty()) {
                start = start.with(name, given.get(place));
            }
        }
        Way way = guards.way(call, frame.root, frame.way);
        Followed found = follow(run, start, way, isInside ? frame.root : run.node());
        frame.mayFail(found.failed());
        return found.returns().stream()
                .map(
                        each ->
                                new Result(
                                        new Point(each.point().states(), here.held()),
                                        each.decisions()))
                .distinct()
                .toList();
    }

    // Statements. Each tells where the code is after it, or null when it does not go on there.

    private Point block(List<? extends StatementTree> lines, Point start, Frame frame) {
        Point here = start;
        for (StatementTree line : lines) {
            if (here == null) {
                return null;
            }
            here = statement(line, here, frame, null);
        }
        return here;
    }

    private Point statement(StatementTree node, Point here, Frame frame, String label) {
        if (here == null) {
            return null; // The condition before it only throws.
        }
        frame.mayFail(here);
        return switch (node.getKind()) {
            case BLOCK -> block(((BlockTree) node).getStatements(), here, frame);
            case RETURN, THROW, BREAK, CONTINUE, YIELD -> {
                leave(node, here, frame);
                yield null;
            }
            case EXPRESSION_STATEMENT ->
                    unused(((ExpressionStatementTree) node).getExpression(), here, frame);
            case VARIABLE -> declare((VariableTree) node, here, frame);
            case IF -> choose((IfTree) node, here, frame);
            case LABELED_STATEMENT -> labeled((LabeledStatementTree) node, here, frame);
            case SWITCH -> choose((SwitchTree) node, here, frame, label);
            case TRY -> attempt((TryTree) node, here, frame);
            case SYNCHRONIZED -> {
                SynchronizedTree block = (SynchronizedTree) node;
                Point inside = value(block.getExpression(), here, frame).point();
                yield inside == null ? null : statement(block.getBlock(), inside, frame, null);
            }
            case WHILE_LOOP, DO_WHILE_LOOP, FOR_LOOP, ENHANCED_FOR_LOOP ->
                    repeat(node, here, frame, label);
            case CLASS, INTERFACE, ENUM, RECORD -> here;
            default -> parts(node, here, frame);
        };
    }

    private void leave(StatementTree node, Point here, Frame frame) {
        if (node instanceof ReturnTree answer) {
            frame.returns.addAll(
                    answer.getExpression() == null
                            ? List.of(new Result(here, PLAIN))
                            : answers(answer.getExpression(), here, frame));
        } else if (node instanceof ThrowTree thrown) {
            Point end = value(thrown.getExpression(), here, frame).point();
            if (end != null) {
                reading.addRaises(end.states());
                frame.mayFail(end);
            }
        } else if (node instanceof YieldTree yielded) {
            if (!frame.yields.isEmpty()) {
                frame.yields.element().addAll(ways(yielded.getValue(), here, frame));
            }
        } else if (node instanceof BreakTree jump) {
            jump(jump.getLabel(), false, frame).ifPresent(each -> each.breaks().add(here));
        } else if (node instanceof ContinueTree jump) {
            jump(jump.getLabel(), true, frame).ifPresent(each -> each.continues().add(here));
        }
    }

    private static java.util.Optional<Jump> jump(CharSequence label, boolean goesOn, Frame frame) {
        return frame.jumps.stream()
                .filter(each -> label == null || label.toString().equals(each.label()))
                .filter(each -> each.isLoop() || !goesOn && (label != null || each.label() == null))
                .findFirst();
    }

    private Point declare(VariableTree node, Point here, Frame frame) {
        Tree value = node.getInitializer();
        return value == null ? here : give(program.element(node), value, here, frame).point();
    }

    /** What a variable gets. */
    private Result give(Element name, Tree value, Point here, Frame frame) {
        Result found = value(value, here, frame);
        if (found.point() == null || name == null || !Sdk.isOutcome(name.asType())) {
            return found;
        }
        return new Result(found.point().with(name, found.decisions()), found.decisions());
    }

    private Point choose(IfTree node, Point here, Frame frame) {
        Sides sides = condition(node.getCondition(), here, frame);
        Point yes =
                sides.yes() == null
                        ? null
                        : statement(node.getThenStatement(), sides.yes(), frame, null);
        Point no =
                sides.no() == null || node.getElseStatement() == null
                        ? sides.no()
                        : statement(node.getElseStatement(), sides.no(), frame, null);
        return Point.join(yes, no);
    }

    private Point labeled(LabeledStatementTree node, Point here, Frame frame) {
        Jump around = Jump.of(node.getLabel().toString(), false);
        frame.jumps.push(around);
        Point end = statement(node.getStatement(), here, frame, node.getLabel().toString());
        frame.jumps.pop();
        around.breaks().add(end);
        return Point.join(around.breaks());
    }

    private Point choose(SwitchTree node, Point here, Frame frame, String label) {
        Point begin = value(node.getExpression(), here, frame).point();
        if (begin == null) {
            return null;
        }
        Jump around = Jump.of(label, false);
        frame.jumps.push(around);
        Point end = cases(node.getCases(), begin, frame, around.breaks());
        frame.jumps.pop();
        around.breaks().add(end);
        if (node.getCases().stream().noneMatch(Reader::takesTheRest)) {
            around.breaks().add(begin);
        }
        return Point.join(around.breaks());
    }

    /** Follows the cases of a switch, and tells where the last one ends. */
    private Point cases(
            List<? extends CaseTree> cases, Point begin, Frame frame, Collection<Point> ends) {
        Point through = null;
        for (CaseTree each : cases) {
            if (each.getBody() == null) {
                // A case without "break" goes on in the next one.
                through = block(each.getStatements(), Point.join(begin, through), frame);
            } else if (each.getBody() instanceof StatementTree line) {
                ends.add(statement(line, begin, frame, null));
            } else if (each.getBody() instanceof ExpressionTree line) {
                ends.add(value(line, begin, frame).point());
            }
        }
        return through;
    }

    /** Whether a case is the default. One that looks at types comes only in a whole switch. */
    private static boolean takesTheRest(CaseTree node) {
        return node.getExpressions().isEmpty();
    }

    private Point attempt(TryTree node, Point here, Frame frame) {
        List<Point> body = new ArrayList<>(List.of(here));
        int before = frame.returns.size();
        frame.attempts.push(body);
        Point end = here;
        for (Tree each : node.getResources()) {
            end = resource(each, end, frame);
        }
        if (end != null) {
            end = statement(node.getBlock(), end, frame, null);
        }
        frame.attempts.pop();
        Point anywhere = kept(Point.join(body.stream().distinct().toList()), here);
        List<Point> ends = new ArrayList<>();
        ends.add(end);
        for (CatchTree each : node.getCatches()) {
            ends.add(statement(each.getBlock(), anywhere, frame, null));
        }
        Point after = Point.join(ends);
        if (node.getFinallyBlock() == null) {
            return after;
        }
        Point last = after == null ? anywhere : after;
        int made = frame.returns.size();
        Point finished = statement(node.getFinallyBlock(), last, frame, null);
        if (finished == null) {
            // A return in finally counts, and not the ones before it.
            frame.returns.subList(before, made).clear();
        }
        return after == null ? null : finished;
    }

    private Point resource(Tree node, Point here, Frame frame) {
        if (here == null) {
            return null;
        }
        return node instanceof VariableTree declared
                ? declare(declared, here, frame)
                : value(node, here, frame).point();
    }

    /** The states of one point with the variables of another. */
    private static Point kept(Point states, Point variables) {
        return new Point(states.states(), variables.held());
    }

    private Point repeat(StatementTree node, Point start, Frame frame, String label) {
        Point here = start;
        Tree condition = null;
        List<? extends StatementTree> after = List.of();
        StatementTree body;
        if (node instanceof ForLoopTree loop) {
            here = block(loop.getInitializer(), here, frame);
            condition = loop.getCondition();
            after = loop.getUpdate();
            body = loop.getStatement();
        } else if (node instanceof WhileLoopTree loop) {
            condition = loop.getCondition();
            body = loop.getStatement();
        } else if (node instanceof DoWhileLoopTree loop) {
            condition = loop.getCondition();
            body = loop.getStatement();
        } else {
            EnhancedForLoopTree loop = (EnhancedForLoopTree) node;
            here = value(loop.getExpression(), here, frame).point();
            body = loop.getStatement();
        }
        boolean isEndless =
                !(node instanceof EnhancedForLoopTree)
                        && (condition == null || Syntax.isTrue(condition));
        boolean isTestedLast = node instanceof DoWhileLoopTree;
        while (here != null) {
            Jump around = Jump.of(label, true);
            Sides first =
                    condition == null || isTestedLast
                            ? Sides.both(here)
                            : condition(condition, here, frame);
            frame.jumps.push(around);
            around.continues().add(statement(body, first.yes(), frame, null));
            frame.jumps.pop();
            Point end = Point.join(around.continues());
            Point finished = first.no();
            if (isTestedLast) {
                Sides last = end == null ? Sides.both(null) : condition(condition, end, frame);
                end = last.yes();
                finished = last.no();
            } else if (end != null) {
                end = block(after, end, frame);
            }
            Point again = Point.join(here, end);
            if (again.equals(here)) {
                around.breaks().add(isEndless ? null : finished);
                return Point.join(around.breaks());
            }
            here = again;
        }
        return null;
    }

    // Conditions

    /** Where the code can be when a condition is true, and when it is not. */
    private record Sides(Point yes, Point no) {
        static Sides both(Point here) {
            return new Sides(here, here);
        }
    }

    private Sides condition(Tree node, Point here, Frame frame) {
        Tree inner = Syntax.bare(node);
        if (here == null) {
            return new Sides(null, null);
        }
        if (inner instanceof UnaryTree not && inner.getKind() == Tree.Kind.LOGICAL_COMPLEMENT) {
            Sides sides = condition(not.getExpression(), here, frame);
            return new Sides(sides.no(), sides.yes());
        }
        if (inner instanceof BinaryTree both) {
            Tree left = both.getLeftOperand();
            Tree right = both.getRightOperand();
            switch (inner.getKind()) {
                case CONDITIONAL_AND -> {
                    Sides first = condition(left, here, frame);
                    Sides second = condition(right, first.yes(), frame);
                    return new Sides(second.yes(), Point.join(first.no(), second.no()));
                }
                case CONDITIONAL_OR -> {
                    Sides first = condition(left, here, frame);
                    Sides second = condition(right, first.no(), frame);
                    return new Sides(Point.join(first.yes(), second.yes()), second.no());
                }
                case EQUAL_TO, NOT_EQUAL_TO -> {
                    boolean isLeft = Syntax.isNull(Syntax.bare(left));
                    if (isLeft || Syntax.isNull(Syntax.bare(right))) {
                        Sides isNull = whenNull(isLeft ? right : left, here, frame);
                        return inner.getKind() == Tree.Kind.EQUAL_TO
                                ? isNull
                                : new Sides(isNull.no(), isNull.yes());
                    }
                }
                default -> {
                    // Other conditions do not say which decision a variable holds.
                }
            }
        }
        Point after = value(inner, here, frame).point();
        return new Sides(after, after);
    }

    /** Where the code can be when a value is {@code null}, and when it is not. */
    private Sides whenNull(Tree node, Point here, Frame frame) {
        VariableElement variable = program.variable(node);
        List<Decision> held = variable == null ? null : here.held().get(variable);
        if (held == null) {
            Point after = value(node, here, frame).point();
            return new Sides(after, after);
        }
        return new Sides(
                here.with(variable, held.stream().filter(Decision::isNothing).toList()),
                here.with(variable, held.stream().filter(each -> !each.isNothing()).toList()));
    }

    // Expressions

    /** Follows an expression, and tells every decision that it may be. */
    private Result value(Tree node, Point here, Frame frame) {
        List<Result> ways = ways(node, here, frame);
        List<Decision> all = PLAIN;
        for (Result each : ways) {
            all = Point.union(all, each.decisions());
        }
        return new Result(Point.join(ways.stream().map(Result::point).toList()), all);
    }

    /** What a function returns. A library that is not in the class path may give any decision. */
    private List<Result> answers(Tree expression, Point here, Frame frame) {
        List<Result> ways = ways(expression, here, frame);
        if (!program.isUnknown(expression)) {
            return ways;
        }
        List<Decision> unread = List.of(Decision.of(Decision.Kind.UNREAD, Syntax.bare(expression)));
        return ways.stream()
                .map(each -> each.decisions().isEmpty() ? new Result(each.point(), unread) : each)
                .toList();
    }

    /**
     * Follows an expression, and tells which decision belongs to which state of the Flow. It is
     * empty when the code does not go on after it.
     */
    private List<Result> ways(Tree expression, Point here, Frame frame) {
        Tree node = Syntax.bare(expression);
        if (here == null) {
            return List.of();
        }
        if (Syntax.isNull(node)) {
            return List.of(new Result(here, List.of(Decision.nothing(node, true))));
        }
        if (node instanceof LambdaExpressionTree || node instanceof MemberReferenceTree) {
            return List.of(new Result(here, PLAIN));
        }
        if (node instanceof ConditionalExpressionTree choice) {
            Sides sides = condition(choice.getCondition(), here, frame);
            return Stream.concat(
                            ways(choice.getTrueExpression(), sides.yes(), frame).stream(),
                            ways(choice.getFalseExpression(), sides.no(), frame).stream())
                    .toList();
        }
        if (node instanceof SwitchExpressionTree choice) {
            return results(choice, here, frame);
        }
        if (node instanceof MethodInvocationTree call) {
            return call(call, here, frame);
        }
        if (node instanceof AssignmentTree given) {
            Point begin = parts(given.getVariable(), here, frame);
            Element name = program.variable(given.getVariable());
            return List.of(give(name, given.getExpression(), begin, frame));
        }
        Point end = parts(node, here, frame);
        if (end == null) {
            return List.of();
        }
        if (node instanceof NewClassTree) {
            Decision made = decisions.of(Value.of(node, frame.scope()));
            frame.mayFail(end);
            return List.of(new Result(end, made == null ? PLAIN : List.of(made)));
        }
        return List.of(
                new Result(
                        end, Sdk.isOutcome(program.type(node)) ? held(node, end, frame) : PLAIN));
    }

    private List<Result> results(SwitchExpressionTree node, Point here, Frame frame) {
        Point begin = value(node.getExpression(), here, frame).point();
        List<Result> found = new ArrayList<>();
        frame.yields.push(found);
        Point through = null;
        for (CaseTree each : node.getCases()) {
            if (begin == null) {
                break;
            }
            if (each.getBody() instanceof ExpressionTree answer) {
                found.addAll(ways(answer, begin, frame));
            } else if (each.getBody() instanceof StatementTree line) {
                statement(line, begin, frame, null);
            } else {
                through = block(each.getStatements(), Point.join(begin, through), frame);
            }
        }
        frame.yields.pop();
        return List.copyOf(found);
    }

    /** The decisions of a variable, a field or an entry of a table. */
    private List<Decision> held(Tree node, Point here, Frame frame) {
        VariableElement variable = program.variable(node);
        if (variable != null && here.held().containsKey(variable)) {
            return here.held().get(variable);
        }
        Possible all = project.values().of(Value.of(node, frame.scope()));
        List<Decision> found = new ArrayList<>();
        for (Value each : all.values()) {
            Decision made =
                    Syntax.isNull(each.tree()) ? Decision.nothing(node, false) : decisions.of(each);
            found.add(made == null ? Decision.of(Decision.Kind.UNREAD, node) : made);
        }
        if (all.open()) {
            found.add(Decision.of(Decision.Kind.UNREAD, node));
        }
        return found.stream().distinct().toList();
    }

    /** Follows the calls in a piece of code, whatever it is. */
    private Point parts(Tree node, Point start, Frame frame) {
        Point here = start;
        for (Tree part : Syntax.partsOf(node)) {
            if (here == null) {
                return null;
            }
            if (part instanceof ExpressionTree && !isType(part)) {
                here = value(part, here, frame).point();
            } else if (!(part instanceof ClassTree)) {
                here = parts(part, here, frame);
            }
        }
        return here;
    }

    private boolean isType(Tree node) {
        Element element = program.element(node);
        return element != null
                && (element.getKind().isClass()
                        || element.getKind().isInterface()
                        || element.getKind() == javax.lang.model.element.ElementKind.PACKAGE);
    }

    /** Follows an expression on a line of its own: a decision in it is lost. */
    private Point unused(ExpressionTree node, Point here, Frame frame) {
        Result found = value(node, here, frame);
        Tree call = Syntax.bare(node);
        boolean isCall = call instanceof MethodInvocationTree || call instanceof NewClassTree;
        if (isCall && !here.states().isEmpty()) {
            boolean isDirect = decisions.of(Value.of(call, frame.scope())) != null;
            found.decisions().stream()
                    .filter(Decision::isMade)
                    .filter(each -> isDirect || each.kind() != Decision.Kind.COMPLETED)
                    .findFirst()
                    .ifPresent(
                            each ->
                                    reading.addDropped(
                                            new Reading.Dropped(
                                                    new Reading.At(
                                                            here.states().get(0),
                                                            program.place(call)),
                                                    each,
                                                    isDirect)));
        }
        return found.point();
    }

    // Calls

    private List<Result> call(MethodInvocationTree node, Point start, Frame frame) {
        Tree receiver = Syntax.receiver(node);
        Result owner =
                receiver == null || isType(receiver)
                        ? new Result(start, PLAIN)
                        : value(receiver, start, frame);
        Point here = owner.point();
        List<List<Decision>> given = new ArrayList<>();
        for (ExpressionTree argument : node.getArguments()) {
            if (here != null) {
                Result found = value(argument, here, frame);
                here = found.point();
                given.add(found.decisions());
            }
        }
        if (here == null) {
            return List.of();
        }
        note(node, here, frame);
        frame.mayFail(here);
        ExecutableElement method = program.method(node);
        String name = Sdk.nameOf(method);
        Decision made = decisions.of(Value.of(node, frame.scope()));
        if (made != null) {
            return List.of(new Result(here, List.of(made)));
        }
        if (method != null && "java.lang.System.exit".equals(Program.nameOf(method))) {
            reading.addRaises(here.states());
            return List.of();
        }
        if (MOVES.containsKey(name)) {
            return move(node, MOVES.get(name), here, frame);
        }
        boolean isDone =
                method != null
                        && !name.isEmpty()
                        && !method.getModifiers().contains(Modifier.ABSTRACT);
        Function run = isDone ? null : project.functions().callee(node, frame.scope(), 0);
        if (run != null) {
            List<Result> ways = own(run, node, here, given, frame);
            // "() -> kept[0] = decision" keeps it, and a Runnable gives nothing back.
            boolean isKept =
                    Syntax.bodyOf(run.node()) instanceof AssignmentTree
                            && program.type(node).getKind() == TypeKind.VOID;
            return isKept
                    ? ways.stream().map(each -> new Result(each.point(), PLAIN)).toList()
                    : ways;
        }
        boolean isByHand = name.startsWith("FerricStoreClient.") || name.startsWith("FlowSteps.");
        if (isByHand && BY_HAND.contains(simpleName(method)) && mentionsContext(node)) {
            reading.addByHand(here.states());
        }
        return isWritten(node, frame)
                ? List.of(new Result(here, held(node, here, frame)))
                : other(node, method, new Result(here, owner.decisions()), given, frame);
    }

    private static String simpleName(ExecutableElement method) {
        return method == null ? "" : method.getSimpleName().toString();
    }

    /**
     * Whether what a call gives is written elsewhere in the code, as for {@code answers.get(size)}
     * and {@code decision.outcome()}.
     */
    private boolean isWritten(MethodInvocationTree node, Frame frame) {
        return Sdk.isOutcome(program.type(node))
                && project.values().of(Value.of(node, frame.scope())).values().stream()
                        .noneMatch(each -> node.equals(each.tree()));
    }

    private void note(MethodInvocationTree node, Point here, Frame frame) {
        reading.addCall(
                new Reading.CallMade(
                        node,
                        frame.scope(),
                        contextAt(node),
                        frame.root,
                        frame.way,
                        Reading.noStates()),
                here.states());
    }

    /** Follows {@code ctx.step} and {@code ctx.advance}, which move the Flow at once. */
    private List<Result> move(MethodInvocationTree node, int place, Point here, Frame frame) {
        if (place > 0) {
            // What it returns is a value. Its calls count, and they run before the Flow moves.
            Value run = Value.of(Syntax.argument(node, 1), frame.scope());
            TypeMirror type = program.method(node).getParameters().get(1).asType();
            for (Function each :
                    project.functions().of(run, project.functions().onlyMethod(type))) {
                own(each, node, here, List.of(), frame);
            }
        }
        Names targets = project.texts().of(Value.of(Syntax.argument(node, place), frame.scope()));
        if (targets == null) {
            reading.addComputed(here.states(), program.place(node));
            return List.of(new Result(here.moved(List.of()), PLAIN));
        }
        reading.addEdges(here.states(), targets, By.STEP, program.place(node), false);
        Point moved = here.moved(targets.texts());
        frame.mayFail(moved);
        return List.of(new Result(moved, PLAIN));
    }

    /** Follows a call of code that is not in the project, with the functions that it gets. */
    private List<Result> other(
            MethodInvocationTree node,
            ExecutableElement method,
            Result owner,
            List<List<Decision>> given,
            Frame frame) {
        Point here = owner.point();
        List<Point> ends = new ArrayList<>();
        List<Decision> made = new ArrayList<>();
        for (int place = 0; place < node.getArguments().size(); place++) {
            Tree argument = Syntax.bare(node.getArguments().get(place));
            boolean isAnswer = simpleName(method).startsWith("completed");
            given.get(place).stream()
                    .map(
                            each ->
                                    isAnswer || !each.isNothing()
                                            ? each
                                            : Decision.nothing(node, false))
                    .forEach(made::add);
            if (argument instanceof MemberReferenceTree reference
                    && decisions.of(reference) != null) {
                made.add(decisions.of(reference));
            }
            for (Function each : functionsGiven(method, place, Value.of(argument, frame.scope()))) {
                List<List<Decision>> passed =
                        Collections.nCopies(
                                Syntax.parametersOf(each.node()).size(), owner.decisions());
                for (Result end : own(each, node, here, passed, frame)) {
                    ends.add(end.point());
                    made.addAll(end.decisions());
                }
            }
        }
        if (ends.isEmpty() || !CALLS_IT.contains(simpleName(method))) {
            ends.add(here);
        }
        Point end = Point.join(ends);
        if (givesContext(node, method)) {
            reading.addByHand(here.states());
        }
        if (simpleName(method).startsWith("failed")) {
            reading.addRaises(here.states()); // CompletableFuture.failedFuture(error)
        }
        if (!Sdk.isOutcome(program.type(node))) {
            return List.of(new Result(end, PLAIN));
        }
        if (!REPLACES.contains(simpleName(method))) {
            made.addAll(owner.decisions());
        }
        // A library can only give back a decision that it got.
        if (made.isEmpty() && !holdsNothing(node, method)) {
            made.add(Decision.of(Decision.Kind.UNREAD, node));
        }
        return List.of(new Result(end, made.stream().distinct().toList()));
    }

    /** Whether it gives an empty {@code Optional} or list, or a stage that failed. */
    private static boolean holdsNothing(MethodInvocationTree node, ExecutableElement method) {
        if (method == null) {
            return false;
        }
        String name = Program.nameOf(method);
        return name.startsWith("java.util.")
                && (method.getModifiers().contains(Modifier.STATIC) && node.getArguments().isEmpty()
                        || name.endsWith(".failedFuture")
                        || name.endsWith(".failedStage"));
    }

    /** The functions that a method of another library gets at a place. */
    private List<Function> functionsGiven(ExecutableElement method, int place, Value argument) {
        if (method == null || method.getParameters().isEmpty()) {
            return List.of();
        }
        List<? extends VariableElement> all = method.getParameters();
        TypeMirror type = all.get(Math.min(place, all.size() - 1)).asType();
        ExecutableElement called = project.functions().onlyMethod(type);
        return called == null ? List.of() : project.functions().of(argument, called);
    }

    /**
     * Whether other code gets the {@code WorkflowContext} as one, so that it can move the Flow. A
     * log that takes anything does not.
     */
    private boolean givesContext(MethodInvocationTree node, ExecutableElement method) {
        return method == null
                ? node.getArguments().stream().anyMatch(each -> Sdk.isContext(program.type(each)))
                : method.getParameters().stream().anyMatch(each -> Sdk.isContext(each.asType()));
    }

    private boolean mentionsContext(Tree node) {
        boolean[] found = {false};
        Syntax.walk(
                node,
                part -> {
                    VariableElement variable = program.variable(part);
                    found[0] = found[0] || variable != null && Sdk.isContext(variable.asType());
                });
        return found[0];
    }

    /** What the functions around a place call the {@code WorkflowContext}, or {@code null}. */
    private String contextAt(Tree node) {
        for (Tree around : program.around(node)) {
            if (around instanceof LambdaExpressionTree || around instanceof MethodTree) {
                for (VariableTree each : Syntax.parametersOf(around)) {
                    Element name = program.element(each);
                    if (name != null && Sdk.isContext(name.asType())) {
                        return name.getSimpleName().toString();
                    }
                }
            }
        }
        return null;
    }
}
