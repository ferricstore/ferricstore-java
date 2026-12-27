package com.ferricstore.check;

import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.ConditionalExpressionTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.SwitchExpressionTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.TypeMirror;

/** Finds the idempotency key that a call sends. */
final class Keys {
    static final Pattern IS_A_KEY = Pattern.compile("(?i)idempoten|paypal-request-id");

    /** Names that one service takes for a key, and that another only writes to its log. */
    private static final Pattern MAY_BE_A_KEY =
            Pattern.compile("(?i)request[-_]?id|dedup|nonce|client[-_]?token");

    /** Types that can hold a key without a word about it in the code. */
    private static final Pattern MAY_HIDE_ONE =
            Pattern.compile(
                    "java\\.lang\\.Object"
                            + "|.*(Map|Headers?|Options|Request|HttpEntity|HttpPost|HttpPatch"
                            + "|HttpUriRequest(Base)?|(?<!Client|Client\\.|Template)Builder)");

    /** Libraries that add no key of their own to a request. */
    private static final Pattern ADDS_NONE =
            Pattern.compile(
                    "(java\\.(io|lang|net|nio|text|time)|jakarta|javax|okhttp3|org\\.apache\\.(hc|http)"
                            + "|org\\.springframework\\.(core|http|mail|util|web)"
                            + "|com\\.(ferricstore|resend|slack|stripe|twilio)"
                            + "|software\\.amazon\\.awssdk)\\..*");

    /** Libraries that leave what they get as it is. */
    private static final Pattern CHANGES_NOTHING =
            Pattern.compile(
                    "(java\\.util|com\\.fasterxml|com\\.google\\.gson|org\\.slf4j|tools\\.jackson)\\..*");

    /** Methods whose first text is the name of what they get next. */
    private static final Pattern TAKES_A_NAME = Pattern.compile("(?i)add|header|put|set|with");

    private static final Pattern TAKES_PAIRS = Pattern.compile("headers|of|headersOf");

    private final Project project;
    private final Program program;
    private final Changing changing;

    Keys(Project project) {
        this.project = project;
        program = project.program();
        changing = new Changing(project);
    }

    /** Whether a call gets a key, or something that nobody can look into. */
    boolean mayBeGiven(Tree call, Scope around) {
        Look look = look(call, around);
        return look.isOpen
                || look.isNamed
                || look.keys.stream().anyMatch(each -> isNameOfOne(each.name()));
    }

    /**
     * The part of the key of a call that is another one in the next run.
     *
     * @param part such as {@code UUID.randomUUID()}
     * @param at the code that gives the key
     */
    record Change(Tree part, Tree at) {}

    /** What changes in the key of a call, or {@code null}. */
    Change whatChanges(Tree call, Scope around) {
        for (Key each : look(call, around).keys) {
            if (IS_A_KEY.matcher(each.name()).find()) {
                Tree part = changing.partOf(each.value());
                if (part != null) {
                    return new Change(part, each.at());
                }
            }
        }
        return null;
    }

    private static boolean isNameOfOne(String name) {
        return IS_A_KEY.matcher(name).find() || MAY_BE_A_KEY.matcher(name).find();
    }

    private Look look(Tree call, Scope around) {
        return project.ask(() -> lookAt(call, around));
    }

    private Look lookAt(Tree call, Scope around) {
        Look look = new Look();
        look.gives(call, around);
        look.readArguments(call, around, 0);
        Tree owner = Syntax.receiver(call);
        if (owner != null) {
            look.read(Value.of(owner, around), 0);
        }
        return look;
    }

    /** Collects what one call gets, from every line that has a part in it. */
    private final class Look {
        private final List<Key> keys = new ArrayList<>();
        private final Set<Tree> seen = new HashSet<>();
        private final Set<Object> used = new HashSet<>();

        /** Whether it gets something that nobody can look into. */
        private boolean isOpen;

        /** Whether the name of a key is somewhere in the code. */
        private boolean isNamed;

        void read(Value given, int depth) {
            Tree node = Syntax.bare(given.tree());
            if (node == null || project.isTooFar(depth)) {
                isOpen = true;
                return;
            }
            if (!seen.add(node) || program.element(node) instanceof TypeElement) {
                return;
            }
            if (node instanceof LambdaExpressionTree lambda) {
                readFunction(lambda, given.scope());
                return;
            }
            isNamed = isNamed || isNameOfOne(node.toString());
            VariableElement variable = program.variable(node);
            if (node instanceof ConditionalExpressionTree choice) {
                read(given.with(choice.getTrueExpression()), depth + 1);
                read(given.with(choice.getFalseExpression()), depth + 1);
            } else if (node instanceof SwitchExpressionTree choice) {
                Syntax.resultsOf(choice).forEach(each -> read(given.with(each), depth + 1));
            } else if (node instanceof AssignmentTree assigned) {
                read(given.with(assigned.getExpression()), depth + 1);
            } else if (node instanceof NewClassTree made) {
                readNew(made, given.scope(), depth);
            } else if (node instanceof MethodInvocationTree call) {
                readCall(call, given.with(node), depth);
            } else if (variable != null && variable.getConstantValue() == null) {
                readVariable(variable, given.with(node), depth);
            } else {
                Syntax.partsOf(node).stream()
                        .filter(ExpressionTree.class::isInstance)
                        .forEach(each -> read(given.with(each), depth + 1));
            }
        }

        void readArguments(Tree call, Scope scope, int depth) {
            Syntax.arguments(call).forEach(each -> read(Value.of(each, scope), depth + 1));
        }

        /** {@code headers -> headers.set("Idempotency-Key", key)} */
        private void readFunction(LambdaExpressionTree lambda, Scope scope) {
            for (VariableTree each : lambda.getParameters()) {
                VariableElement given = program.variable(each);
                if (given != null && holds(given.asType())) {
                    readUses(given, scope, lambda, 0);
                }
            }
        }

        // What is made here

        private void readNew(NewClassTree made, Scope scope, int depth) {
            gives(made, scope);
            readArguments(made, scope, depth);
            if (made.getClassBody() != null) {
                readClass(made.getClassBody(), scope);
            } else if (!isKnown(made)) {
                hide(made);
            }
        }

        /** {@code new HttpHeaders() {{ set("Idempotency-Key", key); }}} */
        private void readClass(ClassTree body, Scope scope) {
            Syntax.walk(
                    body,
                    node -> {
                        if (node instanceof MethodInvocationTree call) {
                            gives(call, scope);
                        }
                    });
        }

        private void readCall(MethodInvocationTree call, Value itself, int depth) {
            Scope scope = itself.scope();
            gives(call, scope);
            readArguments(call, scope, depth);
            Function made = project.functions().callee(call, scope, 0);
            if (made != null) {
                Syntax.returned(made.node()).stream()
                        .filter(each -> each != null)
                        .forEach(each -> read(Value.of(each, made.scope()), depth + 1));
                return;
            }
            if (isMap(program.classOf(call)) && readRows(itself, depth)) {
                return;
            }
            Tree owner = Syntax.receiver(call);
            if (owner != null) {
                read(itself.with(owner), depth + 1);
            }
            if (!isKnown(call)) {
                hide(call);
            }
        }

        private boolean readRows(Value table, int depth) {
            List<Row> rows = project.tables().rows(table);
            if (rows == null) {
                return false;
            }
            for (Row each : rows) {
                if (each.key() != null && each.value().tree() != null) {
                    add(each.key(), each.value(), each.value().tree(), true);
                    read(each.value(), depth + 1);
                }
            }
            return true;
        }

        private void readVariable(VariableElement variable, Value itself, int depth) {
            isOpen = isOpen || program.isUnknown(itself.tree());
            if (holds(variable.asType())) {
                readUses(variable, itself.scope(), itself.tree(), depth);
            }
            Value bound = Scope.lookup(itself.scope(), variable);
            if (bound != null) {
                if (bound.isUnknown()) {
                    hide(itself.tree());
                } else if (bound.tree() != null) {
                    read(bound, depth + 1);
                }
                return;
            }
            List<Index.Assignment> assigned = project.index().assigned(variable);
            if (assigned.isEmpty()) {
                readCallers(itself, depth);
            }
            Scope scope = variable.getKind() == ElementKind.FIELD ? null : itself.scope();
            for (Index.Assignment each : assigned) {
                if (each.from() == null || each.isPart()) {
                    hide(itself.tree());
                } else {
                    read(Value.of(each.from(), scope), depth + 1);
                }
            }
        }

        /** What the callers of a method give for a parameter. */
        private void readCallers(Value parameter, int depth) {
            Possible all = project.values().of(parameter);
            for (Value each : all.values()) {
                if (each.tree() != null && !each.tree().equals(parameter.tree())) {
                    read(each, depth + 1);
                } else {
                    hide(parameter.tree());
                }
            }
            if (all.open()) {
                hide(parameter.tree());
            }
        }

        // What later lines add

        /** Reads what is done with a request, a builder or a table, wherever it is. */
        private void readUses(VariableElement variable, Scope scope, Tree from, int depth) {
            if (depth > Project.MAX_DEPTH || !used.add(List.of(variable, from))) {
                return;
            }
            for (MethodInvocationTree call : project.index().uses(variable)) {
                // "builder.header("Accept", "json").header("Idempotency-Key", key)"
                for (Tree next = call; next != null; next = callOn(next)) {
                    gives(next, scope);
                    if (seen.add(next)) {
                        readArguments(next, scope, depth);
                    }
                }
            }
            for (Tree call : project.index().receivers(variable)) {
                if (call instanceof MethodInvocationTree one) {
                    readReceiver(one, variable, scope, depth);
                }
            }
        }

        /** The call that is made on what another one gives, or {@code null}. */
        private Tree callOn(Tree call) {
            Tree next = program.parent(program.parent(call));
            return next != null && call.equals(Syntax.receiver(next)) ? next : null;
        }

        /** It is given to another method, which may add a key. */
        private void readReceiver(
                MethodInvocationTree call, VariableElement variable, Scope scope, int depth) {
            Function made = project.functions().callee(call, scope, 0);
            if (made == null) {
                isOpen = isOpen || !isKnown(call) && !changesNothing(call);
                return;
            }
            List<? extends VariableTree> names = Syntax.parametersOf(made.node());
            for (int place = 0; place < names.size(); place++) {
                Tree argument = Syntax.argument(call, place);
                VariableElement inner = program.variable(names.get(place));
                if (inner != null
                        && argument != null
                        && variable.equals(program.variable(argument))) {
                    readUses(inner, made.scope(), call, depth + 1);
                }
            }
        }

        // What has a name

        /**
         * Reads {@code headers.set("Idempotency-Key", key)}, {@code setIdempotencyKey(key)}, and
         * the parameters that a method has names for.
         */
        void gives(Tree call, Scope scope) {
            ExecutableElement method = program.method(call);
            List<? extends ExpressionTree> given = Syntax.arguments(call);
            if (method == null || given.isEmpty()) {
                return;
            }
            String name = method.getSimpleName().toString();
            Value first = Value.of(given.get(0), scope);
            if (given.size() == 1) {
                keys.add(new Key(name, first, call));
            }
            List<? extends VariableElement> parameters = method.getParameters();
            for (int place = 0; place < Math.min(parameters.size(), given.size()); place++) {
                String parameter = parameters.get(place).getSimpleName().toString();
                keys.add(new Key(parameter, first.with(given.get(place)), call));
            }
            int step = TAKES_PAIRS.matcher(name).matches() ? 2 : given.size();
            for (int place = 0; place + 1 < given.size(); place += step) {
                add(
                        first.with(given.get(place)),
                        first.with(given.get(place + 1)),
                        call,
                        TAKES_A_NAME.matcher(name).find());
            }
        }

        private void add(Value name, Value value, Tree at, boolean isName) {
            Names texts = name.tree() == null ? null : project.texts().of(name);
            if (texts != null) {
                texts.texts().forEach(each -> keys.add(new Key(each, value, at)));
            } else if (name.tree() != null && isNameOfOne(name.tree().toString())) {
                keys.add(new Key(name.tree().toString(), value, at));
            } else {
                isOpen = isOpen || isName;
            }
        }

        // What nobody can look into

        /** Notes that the code does not show what is in a value. */
        private void hide(Tree node) {
            TypeElement type = program.classOf(node);
            if (type == null) {
                isOpen = isOpen || program.isUnknown(node);
                return;
            }
            boolean isOwn = program.classes().containsKey(type);
            isNamed =
                    isNamed
                            || isOwn
                                    && type.getEnclosedElements().stream()
                                            .map(each -> each.getSimpleName().toString())
                                            .anyMatch(Keys::isNameOfOne);
            isOpen = isOpen || !isOwn && mayHideOne(type);
        }
    }

    /** Whether something of this type gets its parts from later lines. */
    private boolean holds(TypeMirror of) {
        TypeElement type = Program.classOf(of);
        return type != null && (mayHideOne(type) || program.classes().containsKey(type));
    }

    private static boolean mayHideOne(TypeElement type) {
        return MAY_HIDE_ONE.matcher(type.getQualifiedName()).matches();
    }

    private static boolean isMap(TypeElement type) {
        return type != null && type.getQualifiedName().contentEquals("java.util.Map");
    }

    /** Whether a call is one of a library that adds no key, or of the project itself. */
    private boolean isKnown(Tree call) {
        Element method = program.method(call);
        TypeElement owner = method == null ? null : Program.ownerOf(method);
        if (owner == null) {
            return false;
        }
        boolean isMade = call instanceof NewClassTree;
        return ADDS_NONE.matcher(owner.getQualifiedName()).matches()
                || isMade
                        && (program.classes().containsKey(owner)
                                || CHANGES_NOTHING.matcher(owner.getQualifiedName()).matches());
    }

    private boolean changesNothing(Tree call) {
        Element method = program.method(call);
        TypeElement owner = method == null ? null : Program.ownerOf(method);
        return owner != null && CHANGES_NOTHING.matcher(owner.getQualifiedName()).matches();
    }
}
