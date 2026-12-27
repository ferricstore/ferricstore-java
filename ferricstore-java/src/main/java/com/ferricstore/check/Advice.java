package com.ferricstore.check;

import com.ferricstore.check.Repeats.Repeated;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.Tree;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Writes the advice about what may happen twice. A key that does not fit the place would do harm of
 * its own.
 */
final class Advice {
    private static final String DIES =
            "if the worker dies after this and before the Flow moves on, the handler runs again";

    /** A longer name than this says less, and not more. */
    private static final int LONG_NAME = 60;

    private final Graph graph;
    private final Program program;
    private final List<Repeated> found;
    private final boolean hasPartitions;

    /**
     * Prepares the advice for one workflow.
     *
     * @param found everything that may happen twice in it
     */
    Advice(Graph graph, List<Repeated> found) {
        this.graph = graph;
        this.found = found;
        program = graph.flows().project().program();
        hasPartitions = TargetRules.starts(graph).stream().anyMatch(Flows.Start::namesAPartition);
    }

    /** The states that come to a place, in the order of their handlers. */
    List<String> states(Repeated each) {
        return graph.byLine(each.states());
    }

    /** What to say about one place. */
    Said about(Repeated each) {
        List<String> states = states(each);
        String state = states.get(0);
        Said said =
                switch (each.problem().code()) {
                    case "FLOW101" -> aboutCall(each, state);
                    case "FLOW102" -> aboutKey(each, state);
                    default -> aboutStatement(each, state);
                };
        String others =
                states.stream()
                        .skip(1)
                        .map(Advice::quoted)
                        .collect(Collectors.joining(", ", " (also in ", ")"));
        List<String> fix = new ArrayList<>(List.of(said.fix()));
        fix.addAll(notes(each, states));
        return new Said(
                said.message() + (states.size() > 1 ? others : ""),
                said.why(),
                String.join(". ", fix));
    }

    private static String quoted(String state) {
        return "\"" + state + "\"";
    }

    private static String context(Repeated each) {
        return each.context() == null ? "ctx" : each.context();
    }

    private String key(Repeated each, String state) {
        String context = context(each);
        String key = context + ".id() + \":" + state + "\"";
        return hasPartitions ? context + ".partitionKey() + \":\" + " + key : key;
    }

    private Said aboutCall(Repeated each, String state) {
        Service service = each.problem().service();
        String name = nameOf(each.problem().call());
        String key = key(each, state);
        String why = DIES + " and " + service.again();
        String reserve =
                "reserve it first with "
                        + context(each)
                        + ".client().effectReserve and idempotencyKey("
                        + key
                        + "), call only when the decision is \"reserved\", and confirm it with"
                        + " effectConfirm";
        if (service.takes() == null) {
            return new Said(
                    quoted(state) + " calls " + name + ", which takes no idempotency key",
                    why,
                    reserve
                            + ". When nobody knows whether the first one went out, you decide what"
                            + " is worse: twice or not at all");
        }
        String send = service.takes().replace("KEY", key);
        return new Said(
                quoted(state) + " calls " + name + " without an idempotency key",
                why,
                service.isPerhaps()
                        ? "when the service knows such a key, send it: "
                                + send
                                + ". When it does not, "
                                + reserve
                        : "send a key: " + send);
    }

    /** {@code payments.create(...)}, and {@code rest...retrieve(...)} for a long chain. */
    private String nameOf(Tree call) {
        Tree select = ((MethodInvocationTree) call).getMethodSelect();
        String name = program.code(select);
        Tree first = call;
        while (Syntax.receiver(first) != null) {
            first = Syntax.receiver(first);
        }
        return (name.length() > LONG_NAME
                        ? program.code(first)
                                + "..."
                                + program.method(call).getSimpleName().toString()
                        : name)
                + "(...)";
    }

    private Said aboutKey(Repeated each, String state) {
        return new Said(
                quoted(state)
                        + " makes an idempotency key with "
                        + program.code(each.problem().change())
                        + ", which is another one on each run",
                DIES + " and sends another key, so the call counts as a new one",
                "make the key of what stays the same: " + key(each, state));
    }

    private Said aboutStatement(Repeated each, String state) {
        Statement statement = each.problem().statement();
        String key = key(each, state);
        if (statement.change() != null) {
            return new Said(
                    quoted(state)
                            + " changes "
                            + statement.table()
                            + " by an amount: "
                            + statement.change(),
                    DIES + " and changes it once more",
                    "in the same transaction, first INSERT the key "
                            + key
                            + " into a table where it is unique, with ON CONFLICT DO NOTHING, and"
                            + " make the change only when that added a row");
        }
        return new Said(
                "can "
                        + quoted(state)
                        + " add a second row to "
                        + statement.table()
                        + "? This INSERT has no conflict clause",
                DIES
                        + ": it adds the row again, or fails on every run when a unique constraint"
                        + " forbids that",
                "save the key "
                        + key
                        + " with the row, in a column with a unique constraint, and add ON CONFLICT"
                        + " DO NOTHING");
    }

    /** What else the key has to say at this place. */
    private List<String> notes(Repeated each, List<String> states) {
        List<String> notes = new ArrayList<>();
        String state = states.get(0);
        if (graph.comesAgain(state)) {
            notes.add(
                    "A Flow can come to "
                            + quoted(state)
                            + " again: add the number of the round to the key, counted in a value"
                            + " of the Flow, or the next round is taken for a repeat");
        }
        if (each.isInLoop()) {
            notes.add(
                    "This runs in a loop: add what differs in each turn to the key, such as the id"
                            + " of the item, unless the loop only tries again");
        }
        String code = each.problem().code();
        long same =
                found.stream()
                        .filter(other -> "FLOW101".equals(other.problem().code()))
                        .filter(other -> other.states().contains(state))
                        .count();
        if ("FLOW101".equals(code) && same > 1) {
            notes.add("This state makes more than one such call: give each a key of its own");
        }
        if (states.size() > 1) {
            notes.add("More than one state comes here, and each state needs a key of its own");
        }
        if (each.context() == null) {
            notes.add("Make the key in the handler and hand it to this method");
        }
        return notes;
    }
}
