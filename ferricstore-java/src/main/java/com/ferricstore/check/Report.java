package com.ferricstore.check;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The result of a run.
 *
 * @param files how many files were read
 * @param suppressed how many messages a comment tells to ignore
 */
record Report(
        int files,
        List<Overview> workflows,
        List<Diagnostic> diagnostics,
        int suppressed,
        List<NotRead> unread) {

    /** A place that nothing can be said about before the program runs. */
    record NotRead(String file, int line, String what) {}

    /**
     * Applies every rule to every workflow.
     *
     * @param external the states that something else leaves
     */
    static Report of(Project project, Collection<String> external) {
        Flows flows = Flows.in(project);
        Guards guards = new Guards(project);
        Map<Workflow, Reading> readings = new LinkedHashMap<>();
        flows.workflows().forEach(each -> readings.put(each, Reader.read(project, each, guards)));
        Results results = new Results();
        Repeats repeats = new Repeats(project, guards);
        List<Overview> workflows = new ArrayList<>();
        List<Workflow.Unread> unread = new ArrayList<>();
        readings.forEach(
                (flow, reading) -> {
                    Graph graph = new Graph(flows, flow, readings, external);
                    boolean isFirstMissing = new TargetRules(graph, results).apply();
                    WayRules ways = new WayRules(graph, results, isFirstMissing);
                    ways.apply();
                    new AnswerRules(graph, results).apply();
                    repeats.apply(graph, results);
                    workflows.add(Overview.of(graph, ways.unreached(List.of())));
                    unread.addAll(unreadIn(flow, reading));
                });
        results.checkComments(project.program().files());
        return new Report(
                project.program().files().size(),
                workflows.stream()
                        .sorted(
                                Comparator.comparing(Overview::file)
                                        .thenComparingInt(Overview::line))
                        .toList(),
                results.all(),
                results.suppressed(),
                places(unread));
    }

    /** The places in a workflow that cannot be read. */
    private static List<Workflow.Unread> unreadIn(Workflow flow, Reading reading) {
        List<Workflow.Unread> found = new ArrayList<>(flow.unread());
        for (Reading.At each : reading.computed()) {
            found.add(new Workflow.Unread(each.place(), "the name of the next state"));
        }
        for (Reading.At each : reading.unread()) {
            Handler handler = flow.handlers().get(each.state());
            boolean isHandler = handler != null && handler.run() == null;
            found.add(
                    new Workflow.Unread(
                            each.place(), isHandler ? "the handler" : "what this returns"));
        }
        return found;
    }

    private static List<NotRead> places(List<Workflow.Unread> unread) {
        Set<Object> seen = new HashSet<>();
        return unread.stream()
                .filter(each -> seen.add(each.place().node()))
                .map(
                        each ->
                                new NotRead(
                                        each.place().file().label(),
                                        each.place().line(),
                                        each.what()))
                .sorted(Comparator.comparing(NotRead::file).thenComparingInt(NotRead::line))
                .toList();
    }

    long count(Severity severity) {
        return diagnostics.stream().filter(each -> each.severity() == severity).count();
    }

    // For programs

    /** The result as one JSON object. */
    String asJson() {
        ObjectMapper mapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
        ObjectNode result = mapper.createObjectNode();
        result.put("workflows", workflows.size());
        result.put("errors", count(Severity.ERROR));
        result.put("suppressed", suppressed);
        result.put("not_checked", unread.size());
        ArrayNode places = result.putArray("unread");
        for (NotRead each : unread) {
            places.addObject()
                    .put("file", each.file())
                    .put("line", each.line())
                    .put("what", each.what());
        }
        ArrayNode messages = result.putArray("diagnostics");
        for (Diagnostic each : diagnostics) {
            messages.addObject()
                    .put("code", each.code())
                    .put("severity", each.severity().text())
                    .put("file", each.file())
                    .put("line", each.line())
                    .put("workflow", each.workflow())
                    .put("state", each.state())
                    .put("message", each.said().message())
                    .put("why", each.said().why())
                    .put("fix", each.said().fix());
        }
        ArrayNode graph = result.putArray("graph");
        workflows.forEach(each -> put(each, graph.addObject()));
        try {
            return mapper.writeValueAsString(result) + "\n";
        } catch (JsonProcessingException error) {
            throw new IllegalStateException(error);
        }
    }

    private static void put(Overview workflow, ObjectNode into) {
        into.put("workflow", workflow.workflow())
                .put("file", workflow.file())
                .put("line", workflow.line())
                .put("initial_state", workflow.initialState())
                .put("complete", workflow.isComplete());
        ArrayNode states = into.putArray("states");
        for (Overview.State each : workflow.states()) {
            ObjectNode state = states.addObject();
            state.put("state", each.state()).put("line", each.line());
            ArrayNode next = state.putArray("next");
            each.next()
                    .forEach(way -> next.addObject().put("state", way.state()).put("by", way.by()));
            ArrayNode ends = state.putArray("ends");
            each.ends().forEach(ends::add);
            state.put("reads", each.reads())
                    .put("reached", each.isReached())
                    .put("note", each.note());
        }
    }

    // For people

    /** Each workflow, what is wrong, and a line of totals. */
    String asText() {
        StringBuilder written = new StringBuilder();
        for (Overview each : workflows) {
            line(written, each.workflow() + " (" + each.file() + ":" + each.line() + ")");
            each.states()
                    .forEach(
                            state ->
                                    line(
                                            written,
                                            "  " + state.state() + ways(state) + notes(state)));
            if (!each.isComplete()) {
                line(written, "  ... and states, or handlers, that cannot be read");
            }
            line(written, "");
        }
        for (Diagnostic each : diagnostics) {
            line(
                    written,
                    each.file()
                            + ":"
                            + each.line()
                            + ": "
                            + each.severity().text()
                            + " "
                            + each.code()
                            + ": "
                            + each.said().message());
            line(written, "  why: " + each.said().why());
            line(written, "  fix: " + each.said().fix());
            line(written, "");
        }
        if (!unread.isEmpty()) {
            line(written, "not checked, because it cannot be read before the program runs:");
            unread.forEach(
                    each ->
                            line(
                                    written,
                                    "  " + each.file() + ":" + each.line() + ": " + each.what()));
            line(written, "");
        }
        line(written, totals());
        return written.toString();
    }

    private String totals() {
        if (workflows.isEmpty()) {
            return "no workflow found in " + number(files, "file") + ": nothing was checked";
        }
        return String.join(
                ", ",
                number(workflows.size(), "workflow"),
                number(count(Severity.ERROR), "error"),
                number(count(Severity.WARNING), "warning"),
                number(count(Severity.RECOMMENDATION), "recommendation"),
                suppressed + " suppressed",
                unread.size() + " not checked");
    }

    private static void line(StringBuilder written, String text) {
        written.append(text).append('\n');
    }

    static String ways(Overview.State state) {
        String ways =
                Stream.of(
                                state.next().stream().map(Overview.Step::state).distinct(),
                                state.ends().stream(),
                                Stream.of("?").filter(each -> !state.reads()))
                        .flatMap(each -> each)
                        .collect(Collectors.joining(" | "));
        return ways.isEmpty() ? "" : " -> " + ways;
    }

    private static String notes(Overview.State state) {
        String first = null;
        if (!state.note().isEmpty()) {
            first = "no handler: " + state.note();
        } else if (Boolean.FALSE.equals(state.isReached())) {
            first = "never reached";
        }
        String notes =
                Stream.of(first, state.reads() ? null : "not all of it can be read")
                        .filter(Objects::nonNull)
                        .collect(Collectors.joining("; "));
        return notes.isEmpty() ? "" : "  (" + notes + ")";
    }

    private static String number(long number, String name) {
        return number + " " + name + (number == 1 ? "" : "s");
    }
}
