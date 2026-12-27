package com.ferricstore.check;

import static com.ferricstore.check.Checked.agent;
import static com.ferricstore.check.Checked.app;
import static com.ferricstore.check.Checked.code;
import static com.ferricstore.check.Checked.contains;
import static com.ferricstore.check.Checked.orders;
import static com.ferricstore.check.Checked.state;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The comments in the code, the command and what it prints, and our own examples. */
final class CheckCommandTest {
    private static final String TYPO = "return Outcomes.transition(\"shipp\");";
    private static final String AGAIN = "return Outcomes.transition(\"think\");";
    private static final Path ROOT = Path.of("..").toAbsolutePath().normalize();
    private static final Path GUIDE = ROOT.resolve("docs/check.md");

    private final List<Path> folders = new ArrayList<>();

    @AfterEach
    void removeFolders() {
        folders.forEach(Checked::deleted);
    }

    // Comments that change what is told

    @Test
    void oneRuleCanBeIgnoredOnOneLine() {
        Checked checked = code(orders(TYPO + " // flow: ignore FLOW001")).finds();
        assertEquals(1, checked.report().suppressed());
        code(orders("return Outcomes.transition(\n\"shipp\"); // flow: ignore FLOW001")).finds();
    }

    @Test
    void onlyTheNamedRuleIsIgnored() {
        code(orders(TYPO + " // flow: ignore FLOW003")).finds("FLOW001 error charge");
        code(orders(TYPO + " // flow: ignore FLOW003, FLOW001 it is a test")).finds();
    }

    @ParameterizedTest
    @ValueSource(strings = {"ignore", "ignore all", "exernal", "ignore FLOW999"})
    void aCommentWithoutARuleDoesNothingAndSaysSo(String comment) {
        Checked checked =
                code(orders(TYPO + " // flow: " + comment))
                        .finds("FLOW000 warning", "FLOW001 error charge");
        contains(
                checked.report().diagnostics().get(0).said().message(),
                "\"// flow: " + comment + "\" does nothing");
    }

    @Test
    void otherTextsAreNoComments() {
        code(orders(TYPO + " // flow: this is about water")).finds("FLOW001 error charge");
        code(orders("System.out.println(\"// flow: ignore FLOW001\"); " + TYPO))
                .finds("FLOW001 error charge");
        code(orders("String text = \"\"\"\n  // flow: ignore FLOW999\n  \"\"\"; " + TYPO))
                .finds("FLOW001 error charge");
    }

    @Test
    void aCommentAtAHandlerIsAboutTheHandler() {
        String line = "agent.state(\"think\", ctx -> {";
        code(agent(AGAIN).replace(line, line + " // flow: ignore FLOW003 until it is cancelled"))
                .finds();
        // Inside of it, it is about that line.
        code(agent(AGAIN + " // flow: ignore FLOW003")).finds("FLOW003 error think");
    }

    // The command

    private Path project(Map<String, String> files) {
        Path folder = Checked.written(files);
        folders.add(folder);
        return folder;
    }

    /** What a run of the command gave. */
    private record Run(int code, String out, String complaints) {}

    private static Run run(Path here, String... arguments) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream complaints = new ByteArrayOutputStream();
        int code =
                Main.run(
                        here,
                        List.of(arguments),
                        new PrintStream(out, true, StandardCharsets.UTF_8),
                        new PrintStream(complaints, true, StandardCharsets.UTF_8));
        return new Run(
                code,
                out.toString(StandardCharsets.UTF_8),
                complaints.toString(StandardCharsets.UTF_8));
    }

    @Test
    void theTextShowsTheWorkflowAndHowToCorrectIt() {
        Path here =
                project(
                        Map.of(
                                "src/main/java/App.java",
                                app(
                                        orders(
                                                "return Outcomes.transition(\"waiting\");",
                                                state("lost", TYPO).replace("agent.", "orders."),
                                                "client.signal(\"id\", SignalOptions.builder(\"yes\")"
                                                        + ".ifState(\"waiting\")"
                                                        + ".transitionTo(\"ship\").build());"))));
        Run run = run(here);
        String file = "src/main/java/App.java";
        assertEquals(1, run.code());
        assertEquals("", run.complaints());
        assertEquals(
                blocks(
                        """
                        order (FILE:11)
                          charge -> waiting
                          waiting -> ship  (no handler: a signal moves it on)
                          ship -> completed
                          lost -> shipp  (never reached)
                          shipp  (no handler: nothing here moves it on)

                        FILE:16: warning FLOW004: no Flow comes to "lost"
                          why: nothing leads there from "charge"
                          fix: go to it from another state, or remove it when no Flow is in it any more

                        FILE:16: error FLOW001: "lost" goes to "shipp", which has no handler
                          why: no worker takes a Flow in this state, so it stays there
                          fix: write "ship" if that is what you mean, or add a handler for it. If the Flow \
                        waits there on purpose, for a signal or another program, add no handler, which would \
                        end the wait: mark the line with // flow: external

                        1 workflow, 1 error, 1 warning, 0 recommendations, 0 suppressed, 0 not checked
                        """
                                .replace("FILE", file)),
                blocks(run.out()));
    }

    /** The order of messages about one line is not important. */
    private static Set<String> blocks(String text) {
        return new TreeSet<>(List.of(text.split("\n\n")));
    }

    private static Set<String> keys(JsonNode of) {
        Set<String> keys = new TreeSet<>();
        of.fieldNames().forEachRemaining(keys::add);
        return keys;
    }

    @Test
    void jsonHasWhatAProgramNeeds() throws IOException {
        Path here = project(Map.of("App.java", app(orders(TYPO))));
        Run run = run(here, "--json", ".");
        JsonNode data = new ObjectMapper().readTree(run.out());
        assertEquals(1, run.code());
        assertEquals(1, data.get("errors").asInt());
        assertEquals(1, data.get("workflows").asInt());
        assertEquals(0, data.get("suppressed").asInt());
        assertEquals(0, data.get("not_checked").asInt());
        assertEquals(0, data.get("unread").size());
        assertEquals(
                "[code, file, fix, line, message, severity, state, why, workflow]",
                keys(data.get("diagnostics").get(0)).toString());
        JsonNode graph = data.get("graph").get(0);
        assertEquals(
                "[complete, file, initial_state, line, states, workflow]", keys(graph).toString());
        JsonNode first = graph.get("states").get(0);
        assertEquals("[ends, line, next, note, reached, reads, state]", keys(first).toString());
        assertEquals("shipp", first.get("next").get(0).get("state").asText());
        assertEquals("transition", first.get("next").get(0).get("by").asText());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "if (ctx.payload() == null) { AGAIN }\nreturn missing.Library.choose(ctx);",
                "if (ctx.payload() == null) { AGAIN }\nreturn new missing.Choice(ctx).outcome();",
                "if (ctx.payload() == null) { AGAIN }\nvar out = missing.Library.choose(ctx); return out;"
            })
    void whatALibraryThatIsNotThereReturnsIsNotChecked(String body) throws IOException {
        Path here = project(Map.of("App.java", app(agent(body.replace("AGAIN", AGAIN)))));
        JsonNode data = new ObjectMapper().readTree(run(here, "--json").out());
        // It may end the Flow, so nobody can say that the Flow goes round for ever.
        assertEquals(0, data.get("diagnostics").size(), data.toString());
        assertEquals(1, data.get("not_checked").asInt());
        JsonNode place = data.get("unread").get(0);
        assertEquals("[file, line, what]", keys(place).toString());
        assertEquals("App.java", place.get("file").asText());
    }

    @Test
    void externalStatesAndOptions() {
        Path here =
                project(
                        Map.of(
                                "App.java",
                                app(orders("return Outcomes.transition(\"waiting\");"))));
        assertEquals(1, run(here).code());
        assertEquals(0, run(here, "--external", "waiting", "--external", "more").code());
        assertEquals(0, run(here, "--external=waiting").code());
        Run help = run(here, "--help");
        assertEquals(0, help.code());
        assertEquals("", help.out());
        contains(help.complaints(), "exit code:", "--external STATE");
        Run nonsense = run(here, "--nonsense");
        assertEquals(2, nonsense.code());
        contains(nonsense.complaints(), "--nonsense");
    }

    @ParameterizedTest
    @CsvSource({
        "syntax,syntax/Main.java:2: ",
        "syntax/Main.java,syntax/Main.java:2: ",
        "twice,duplicate class",
        "missing,cannot read missing",
        "words,no Java files in words"
    })
    void codeThatCannotBeRead(String path, String complaint) {
        Path here =
                project(
                        Map.of(
                                "syntax/Main.java", "class Main {\n  void main() {\n",
                                "twice/a/One.java", "class One {}",
                                "twice/b/One.java", "class One {}",
                                "words/read.txt", "nothing"));
        Run run = run(here, path);
        assertEquals(2, run.code(), run.out());
        assertEquals("", run.out());
        contains(run.complaints(), complaint);
    }

    @Test
    void codeWithoutAWorkflow() {
        Run run = run(project(Map.of("Main.java", "class Main {}")));
        assertEquals(0, run.code());
        contains(run.out(), "no workflow found in 1 file");
    }

    @Test
    void testsAndWhatABuildWroteAreNotRead() {
        String wrong = app(orders(TYPO));
        Path here =
                project(
                        Map.of(
                                "src/main/java/Main.java", "class Main {}",
                                "src/test/java/App.java", wrong,
                                "src/integrationTest/java/App.java", wrong,
                                "target/generated/App.java", wrong,
                                ".cache/App.java", wrong));
        contains(run(here, ".").out(), "no workflow found in 1 file");
    }

    @Test
    void aLibraryThatIsNotThereIsNamed() {
        String code = app(orders("missing.Library.post();\n" + TYPO));
        Path here = project(Map.of("App.java", "import missing.Library;\n" + code));
        Run run = run(here);
        assertEquals(1, run.code());
        contains(run.out(), "FLOW001");
        contains(run.complaints(), "not in the class path: missing. What they do is not checked");
    }

    // Our own code

    @Test
    void theExamplesHaveNothingToTell() throws IOException {
        Run run = run(ROOT, "--json", "ferricstore-examples/src/main/java");
        JsonNode data = new ObjectMapper().readTree(run.out());
        assertEquals(0, run.code(), run.out());
        assertEquals(0, data.get("diagnostics").size(), run.out());
        assertTrue(data.get("workflows").asInt() >= 3, run.out());
    }

    private static String inGuide(String begin) throws IOException {
        Pattern program =
                Pattern.compile(
                        "```java\n(import (?:(?!```).)*?" + begin + ".*?)```", Pattern.DOTALL);
        return program.matcher(Files.readString(GUIDE))
                .results()
                .map(each -> each.group(1))
                .findFirst()
                .orElseThrow();
    }

    @Test
    void theGuideShowsWhatTheCommandPrints() throws IOException {
        String file = "src/main/java/OrderWorkflow.java";
        Run run = run(project(Map.of(file, inGuide("class OrderWorkflow"))));
        assertEquals(1, run.code());
        contains(Files.readString(GUIDE), "```text\n" + run.out() + "```");
    }

    @Test
    void theGuideDescribesEveryRule() throws IOException {
        Set<String> told =
                Pattern.compile("(?m)^\\| (FLOW\\d+) \\|")
                        .matcher(Files.readString(GUIDE))
                        .results()
                        .map((MatchResult each) -> each.group(1))
                        .collect(Collectors.toCollection(TreeSet::new));
        assertEquals(new TreeSet<>(Results.CODES), told);
    }

    @Test
    void theRecipeOfTheGuideHasNothingToTell() throws IOException {
        String recipe = inGuide("class Packing");
        Checked.files(Map.of("Packing.java", recipe)).finds();
        // Its check is what makes it safe.
        String without =
                recipe.replace(
                        "if (isNew(db, ctx.id() + \":pack\")) {",
                        "isNew(db, ctx.id() + \":pack\");\n{");
        Checked.files(Map.of("Packing.java", without)).finds("FLOW103 recommendation pack");
    }
}
