package com.ferricstore.check;

import com.sun.source.tree.MemberReferenceTree;
import com.sun.source.tree.Tree;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Reads what {@code Outcomes.transition("paid")} and the other methods and types decide. */
final class Decisions {
    private static final String SUCCESS = "success";

    private final Project project;

    Decisions(Project project) {
        this.project = project;
    }

    /** The decision that a call or a {@code new} makes, or {@code null}. */
    Decision of(Value made) {
        Tree node = made.tree();
        Decision.Kind kind =
                node == null ? null : Sdk.DECISIONS.get(Sdk.nameOf(project.program().method(node)));
        if (kind == null) {
            return null;
        }
        return switch (kind) {
            case TRANSITION -> {
                Names targets = project.texts().of(setting(made, "toState"));
                yield Decision.transition(node, targets, !setting(made, "runAtMs").isEmpty());
            }
            case CHILDREN -> children(made);
            default -> Decision.of(kind, node);
        };
    }

    /** The decision that {@code Outcomes::complete} makes, or {@code null}. */
    Decision of(MemberReferenceTree reference) {
        Decision.Kind kind = Sdk.DECISIONS.get(Sdk.nameOf(project.program().method(reference)));
        return kind == null ? null : Decision.of(kind, reference);
    }

    private Setting setting(Value made, String name) {
        return project.options().of(made, name);
    }

    private Decision children(Value made) {
        List<String> ends =
                ignoresFailedChildren(made) ? List.of(SUCCESS) : List.of(SUCCESS, "failure");
        Map<String, Names> after = new LinkedHashMap<>();
        for (String end : ends) {
            after.put(end, project.texts().of(setting(made, end)));
        }
        return Decision.children(
                made.tree(), project.texts().of(setting(made, "waitState")), after);
    }

    /**
     * Whether children that failed never send their parent to the state {@code failure}. With
     * {@code any} it goes there when not one of them went well.
     */
    private boolean ignoresFailedChildren(Value made) {
        Setting mode = setting(made, "waitMode");
        return "ignore".equals(project.texts().one(setting(made, "onChildFailed")))
                && (mode.isEmpty() || "all".equals(project.texts().one(mode)));
    }
}
