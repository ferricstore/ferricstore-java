package com.ferricstore.check;

import java.util.List;
import java.util.Map;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.PackageElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.IntersectionType;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.type.WildcardType;

/** What the checker knows of this library: the names of its methods and types. */
final class Sdk {
    /** Where a Flow starts when nothing else is said. */
    static final String FIRST_STATE = "queued";

    /** The states that only the server ends a Flow with, and what a handler writes instead. */
    static final Map<String, String> END_STATES =
            Map.of(
                    "completed", "return Outcomes.complete(...)",
                    "failed", "return Outcomes.fail(...)",
                    "cancelled",
                            "return Outcomes.fail(...), or cancel the Flow from outside its handler");

    /** Every state that the server refuses as a target. */
    static final Map<String, String> RESERVED =
            Map.of(
                    "completed", END_STATES.get("completed"),
                    "failed", END_STATES.get("failed"),
                    "cancelled", END_STATES.get("cancelled"),
                    "running",
                            "a state of your own: the server calls a Flow running while a worker holds it");

    /** What a handler can decide, by the methods and types that say it. */
    static final Map<String, Decision.Kind> DECISIONS =
            Map.ofEntries(
                    Map.entry("Outcomes.transition", Decision.Kind.TRANSITION),
                    Map.entry("Outcomes.complete", Decision.Kind.COMPLETED),
                    Map.entry("Outcomes.fail", Decision.Kind.FAILED),
                    Map.entry("Outcomes.retry", Decision.Kind.RETRY),
                    Map.entry("Outcomes.release", Decision.Kind.RELEASE),
                    Map.entry("Outcomes.waitForChildren", Decision.Kind.CHILDREN),
                    Map.entry("TransitionOutcome.new", Decision.Kind.TRANSITION),
                    Map.entry("CompleteOutcome.new", Decision.Kind.COMPLETED),
                    Map.entry("FailOutcome.new", Decision.Kind.FAILED),
                    Map.entry("RetryOutcome.new", Decision.Kind.RETRY),
                    Map.entry("ReleaseOutcome.new", Decision.Kind.RELEASE),
                    Map.entry("WaitForChildrenOutcome.new", Decision.Kind.CHILDREN),
                    Map.entry("WaitForChildrenOutcome.Builder.build", Decision.Kind.CHILDREN));

    private static final String PACKAGE = "com.ferricstore";

    private static final List<String> OUTCOMES =
            List.of(
                    "Outcome",
                    "TransitionOutcome",
                    "CompleteOutcome",
                    "FailOutcome",
                    "RetryOutcome",
                    "ReleaseOutcome",
                    "WaitForChildrenOutcome");

    /** What the parameters of a method are called. A compiled class does not say that. */
    private static final Map<String, List<String>> PARAMETERS =
            Map.ofEntries(
                    Map.entry("Outcomes.transition", List.of("toState", "payload")),
                    Map.entry(
                            "Outcomes.waitForChildren",
                            List.of("children", "waitState", "success", "failure")),
                    Map.entry(
                            "WaitForChildrenOutcome.builder",
                            List.of("children", "waitState", "success", "failure")),
                    Map.entry("CreateOptions.builder", List.of("id", "type")),
                    Map.entry("CreateManyOptions.builder", List.of("type", "items")),
                    Map.entry(
                            "StartAndClaimOptions.builder",
                            List.of("id", "type", "initialState", "worker")),
                    Map.entry("ClaimDueOptions.builder", List.of("type", "worker")),
                    Map.entry("CompleteAndClaimOptions.builder", List.of("claim")),
                    Map.entry("PushSubscriptionOptions.builder", List.of("claim")),
                    Map.entry("TransitionOptions.builder", List.of("id", "fromState", "toState")),
                    Map.entry(
                            "TransitionManyOptions.builder",
                            List.of("fromState", "toState", "items")),
                    Map.entry("SpawnChildrenOptions.builder", List.of("parentFlowId", "children")),
                    Map.entry(
                            "FlowSteps.ContinueOptions.builder",
                            List.of("id", "leaseToken", "fencingToken", "fromState", "toState")),
                    Map.entry("FlowSteps.RunManyOptions.builder", List.of("type", "items")),
                    Map.entry("FlowSchedules.CreateOptions.builder", List.of("target")),
                    Map.entry("FlowStatePolicy.fifo", List.of("retry")),
                    Map.entry("FlowStatePolicy.parallel", List.of("retry")),
                    Map.entry("SignalOptions.builder", List.of("signal")));

    private Sdk() {}

    /** {@code Outcomes.transition} for a method of this library, and {@code ""} for any other. */
    static String nameOf(ExecutableElement method) {
        if (method == null) {
            return "";
        }
        String owner = typeName(Program.ownerOf(method));
        if (owner.isEmpty()) {
            return "";
        }
        return owner
                + (method.getKind() == ElementKind.CONSTRUCTOR
                        ? ".new"
                        : "." + method.getSimpleName());
    }

    /** {@code SignalOptions.Builder} for a type of this library, and {@code ""} for any other. */
    static String typeName(TypeElement type) {
        if (type == null) {
            return "";
        }
        String name = type.getSimpleName().toString();
        if (type.getEnclosingElement() instanceof TypeElement outer) {
            String before = typeName(outer);
            return before.isEmpty() ? "" : before + "." + name;
        }
        return type.getEnclosingElement() instanceof PackageElement owner
                        && owner.getQualifiedName().contentEquals(PACKAGE)
                ? name
                : "";
    }

    static boolean isContext(TypeMirror type) {
        return "WorkflowContext".equals(typeName(Program.classOf(type)));
    }

    /** Whether a value of this type is a decision about a Flow, or holds one. */
    static boolean isOutcome(TypeMirror type) {
        return isOutcome(type, 0);
    }

    private static boolean isOutcome(TypeMirror type, int depth) {
        if (type instanceof WildcardType any) {
            return isOutcome(any.getExtendsBound(), depth);
        }
        if (type instanceof IntersectionType several) {
            return several.getBounds().stream().anyMatch(each -> isOutcome(each, depth));
        }
        if (depth > 2 || !(type instanceof DeclaredType declared)) {
            return false;
        }
        return OUTCOMES.contains(typeName(Program.classOf(type)))
                || declared.getTypeArguments().stream()
                        .anyMatch(each -> isOutcome(each, depth + 1));
    }

    /** The names of what a method or a constructor of this library gets. */
    static List<String> parametersOf(String name, ExecutableElement method) {
        if (method.getKind() == ElementKind.CONSTRUCTOR) {
            TypeElement owner = Program.ownerOf(method);
            return owner == null
                    ? List.of()
                    : owner.getRecordComponents().stream()
                            .map(each -> each.getSimpleName().toString())
                            .toList();
        }
        return PARAMETERS.getOrDefault(name, List.of());
    }

    static boolean isStaticFactory(String name) {
        return PARAMETERS.containsKey(name);
    }
}
