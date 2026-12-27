package com.ferricstore.check;

import com.sun.source.tree.ClassTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.MemberReferenceTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.TypeMirror;

/** Finds the code that a call runs, also through interfaces, lambdas and {@code this::charge}. */
final class Functions {
    private final Project project;
    private final Map<ExecutableElement, List<Tree>> callers = new HashMap<>();

    /** The compiler is slow to answer these, and they are asked again and again. */
    private final Map<Member, Optional<ExecutableElement>> implementations = new HashMap<>();

    private final Map<Member, List<ExecutableElement>> choices = new HashMap<>();

    /** A method, as it is called on something of a type. */
    private record Member(TypeElement type, ExecutableElement method) {}

    Functions(Project project) {
        this.project = project;
    }

    private Program program() {
        return project.program();
    }

    // Which code a call runs

    /**
     * The function of the project that a call runs, with what the call gives to its parameters.
     * {@code null} when that is not one, or not sure.
     */
    Function callee(MethodInvocationTree call, Scope around, int depth) {
        ExecutableElement method = program().method(call);
        if (method == null || depth > Project.MAX_DEPTH || method.getKind() != ElementKind.METHOD) {
            return null;
        }
        boolean isAbstract = method.getModifiers().contains(Modifier.ABSTRACT);
        if (!isAbstract && !Sdk.nameOf(method).isEmpty()) {
            return null; // What this library does is known by its name.
        }
        Value owner =
                method.getModifiers().contains(Modifier.STATIC)
                        ? null
                        : project.values().receiver(call, method, around);
        boolean isSuper =
                call.getMethodSelect() instanceof MemberSelectTree select
                        && Syntax.isSuper(select.getExpression());
        Function found = isSuper ? declared(method, owner) : target(method, owner, depth + 1);
        return found == null ? null : bind(found, call, around);
    }

    private Function target(ExecutableElement method, Value owner, int depth) {
        if (owner == null || method.getModifiers().contains(Modifier.PRIVATE)) {
            return declared(method, owner);
        }
        Possible owners = project.values().follow(owner, depth + 1);
        List<Function> found = new ArrayList<>();
        boolean isKnown = !owners.open();
        for (Value each : owners.values()) {
            Function one = ofValue(each, method);
            isKnown = isKnown && one != null;
            if (one != null) {
                found.add(one);
            }
        }
        if (found.isEmpty()) {
            return byType(method, owner);
        }
        Function first = found.get(0);
        if (!isKnown || !found.stream().allMatch(each -> each.node().equals(first.node()))) {
            return null;
        }
        return found.size() > 1 && program().element(first.node()) instanceof ExecutableElement one
                ? declared(one, owner)
                : first;
    }

    /** The code of a method in something that was made in the code. */
    private Function ofValue(Value owner, ExecutableElement method) {
        Tree node = owner.tree();
        boolean isAbstract = method.getModifiers().contains(Modifier.ABSTRACT);
        if (node instanceof LambdaExpressionTree && isAbstract) {
            return new Function(node, owner.scope());
        }
        if (node instanceof MemberReferenceTree reference && isAbstract) {
            return referenced(reference, owner.scope());
        }
        if (node instanceof NewClassTree made) {
            TypeElement type =
                    made.getClassBody() == null
                            ? program().classOf(made)
                            : (TypeElement) program().element(made.getClassBody());
            return type == null ? null : declared(implementation(type, method), owner);
        }
        return null;
    }

    /** The method that {@code this::charge} names. */
    private Function referenced(MemberReferenceTree reference, Scope scope) {
        ExecutableElement method = program().method(reference);
        if (method == null || method.getKind() != ElementKind.METHOD) {
            return null;
        }
        if (method.getModifiers().contains(Modifier.STATIC)) {
            return declared(method, null);
        }
        ExpressionTree owner = reference.getQualifierExpression();
        return program().element(owner) instanceof TypeElement && !Syntax.isThis(owner)
                ? null
                : target(method, Value.of(owner, scope), 0);
    }

    /** The code of a method, when only the class of its owner is known. */
    private Function byType(ExecutableElement method, Value owner) {
        TypeElement type = owner.tree() == null ? null : program().classOf(owner.tree());
        if (type == null
                || !program().classes().containsKey(type)
                || project.index().hasLambdaFor(type)) {
            return null;
        }
        List<ExecutableElement> found =
                choices.computeIfAbsent(new Member(type, method), this::allOf);
        return found.size() == 1 ? declared(found.get(0), owner) : null;
    }

    /** The code of a method in each class that something of this type may be of. */
    private List<ExecutableElement> allOf(Member called) {
        TypeElement type = called.type();
        List<ExecutableElement> found = new ArrayList<>();
        for (Map.Entry<TypeElement, ClassTree> each : program().classes().entrySet()) {
            TypeElement one = each.getKey();
            if (!one.getModifiers().contains(Modifier.ABSTRACT)
                    && one.getKind() != ElementKind.INTERFACE
                    && program().isSubclass(one, type)) {
                ExecutableElement code = implementation(one, called.method());
                if (code != null && !found.contains(code)) {
                    found.add(code);
                }
            }
        }
        return found;
    }

    /** The method that runs when {@code method} is called on something of this class. */
    private ExecutableElement implementation(TypeElement type, ExecutableElement method) {
        return implementations
                .computeIfAbsent(
                        new Member(type, method),
                        each -> Optional.ofNullable(implementationOf(type, method)))
                .orElse(null);
    }

    private ExecutableElement implementationOf(TypeElement type, ExecutableElement method) {
        for (Element each : program().elements().getAllMembers(type)) {
            if (each instanceof ExecutableElement one
                    && one.getSimpleName().equals(method.getSimpleName())
                    && !one.getModifiers().contains(Modifier.ABSTRACT)
                    && (one.equals(method) || program().elements().overrides(one, method, type))) {
                return one;
            }
        }
        return null;
    }

    private Function declared(ExecutableElement method, Value owner) {
        MethodTree code = method == null ? null : program().methods().get(method);
        if (code == null || code.getBody() == null) {
            return null;
        }
        TypeElement type = Program.ownerOf(method);
        boolean isInside =
                owner != null
                        && type != null
                        && type.getNestingKind().isNested()
                        && !isMember(type);
        return new Function(
                code,
                owner == null || type == null
                        ? null
                        : thisIs(type, owner, isInside ? owner.scope() : null));
    }

    /** A class in a method sees the parameters around it, and one in another class does not. */
    private static boolean isMember(TypeElement type) {
        return type.getEnclosingElement() instanceof TypeElement;
    }

    static Scope thisIs(TypeElement type, Value owner, Scope outer) {
        return new Scope(outer, Map.of(type, owner));
    }

    // What the parameters are given

    private Function bind(Function function, Tree call, Scope around) {
        return new Function(
                function.node(), new Scope(function.scope(), given(function.node(), call, around)));
    }

    /** A constructor, with what {@code new} gives to its parameters. */
    Function bind(ExecutableElement constructor, MethodTree code, Tree call, Value made) {
        Scope inside = thisIs(Program.ownerOf(constructor), made, null);
        return new Function(code, new Scope(inside, given(code, call, made.scope())));
    }

    /** What a call gives to the parameters of a function. */
    Map<Element, Value> given(Tree function, Tree call, Scope around) {
        List<? extends VariableTree> parameters = Syntax.parametersOf(function);
        boolean hasRest =
                program().element(function) instanceof ExecutableElement method
                        && method.isVarArgs();
        Map<Element, Value> given = new HashMap<>();
        for (int place = 0; place < parameters.size(); place++) {
            boolean isRest = hasRest && place == parameters.size() - 1;
            Element name = program().element(parameters.get(place));
            ExpressionTree argument = isRest ? null : Syntax.argument(call, place);
            if (name != null) {
                given.put(name, argument == null ? Value.UNKNOWN : Value.of(argument, around));
            }
        }
        return given;
    }

    /** The calls of a method, also through what it overrides. {@code null} when others call it. */
    List<Tree> callersOf(ExecutableElement method) {
        if (callers.containsKey(method)) {
            return callers.get(method);
        }
        List<Tree> found = new ArrayList<>(project.index().callers(method));
        boolean isOpen = !project.index().references(method).isEmpty();
        TypeElement owner = Program.ownerOf(method);
        if (method.getKind() == ElementKind.METHOD && owner != null) {
            for (ExecutableElement each : overridden(method, owner)) {
                found.addAll(project.index().callers(each));
                isOpen =
                        isOpen
                                || !program().classes().containsKey(Program.ownerOf(each))
                                || !project.index().references(each).isEmpty();
            }
        }
        List<Tree> answer = isOpen ? null : found;
        callers.put(method, answer);
        return answer;
    }

    /** The methods of other types that a method stands for. */
    private List<ExecutableElement> overridden(ExecutableElement method, TypeElement owner) {
        return above(owner.asType()).stream()
                .flatMap(type -> type.getEnclosedElements().stream())
                .filter(each -> each.getSimpleName().equals(method.getSimpleName()))
                .filter(ExecutableElement.class::isInstance)
                .map(ExecutableElement.class::cast)
                .filter(each -> program().elements().overrides(method, each, owner))
                .toList();
    }

    /** Every class and interface that a type extends. */
    private Set<TypeElement> above(TypeMirror type) {
        Set<TypeElement> found = new LinkedHashSet<>();
        for (TypeMirror each : program().types().directSupertypes(type)) {
            TypeElement one = Program.classOf(each);
            if (one != null) {
                found.add(one);
                found.addAll(above(each));
            }
        }
        return found;
    }

    // Functions that are given as values

    /**
     * The functions that an expression stands for.
     *
     * @param given the expression
     * @param method the method that will be called on it
     */
    List<Function> of(Value given, ExecutableElement method) {
        if (method == null) {
            return List.of();
        }
        List<Function> found = new ArrayList<>();
        Possible all = project.values().of(given);
        for (Value each : all.values()) {
            Function one = ofValue(each, method);
            if (one == null) {
                one = byType(method, each);
            }
            if (one != null && !found.contains(one)) {
                found.add(one);
            }
        }
        Function typed = found.isEmpty() ? byType(method, given) : null;
        return typed == null ? found : List.of(typed);
    }

    /** The method that a functional interface is about, or {@code null}. */
    ExecutableElement onlyMethod(TypeMirror of) {
        TypeElement type = Program.classOf(of);
        if (type == null || type.getKind() != ElementKind.INTERFACE) {
            return null;
        }
        List<ExecutableElement> all =
                program().elements().getAllMembers(type).stream()
                        .filter(each -> each.getModifiers().contains(Modifier.ABSTRACT))
                        .filter(ExecutableElement.class::isInstance)
                        .map(ExecutableElement.class::cast)
                        .toList();
        return all.size() == 1 ? all.get(0) : null;
    }
}
