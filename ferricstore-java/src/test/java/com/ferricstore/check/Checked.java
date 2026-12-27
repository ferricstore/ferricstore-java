package com.ferricstore.check;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.tools.ToolProvider;

/** What one run said about the code that a test writes. */
final class Checked {
    /** The names that the code of a test begins with. */
    static final String IMPORTS =
            """
            import com.ferricstore.*;
            import java.util.*;
            import java.util.concurrent.*;
            import java.util.function.*;
            """;

    private static final String CLIENT =
            """

            class App {
                static final FerricStoreClient client = FerricStoreClient.connect("ferric://127.0.0.1:6388");
                static final WorkflowClient flows = new WorkflowClient(client);
            """;

    private static final Path LIBRARIES = compiled();

    private final Report report;
    private final Map<String, String> files;

    private Checked(Report report, Map<String, String> files) {
        this.report = report;
        this.files = files;
    }

    /** Writes the files, and checks them. */
    static Checked files(Map<String, String> files, String... external) {
        Path folder = written(files);
        try {
            Loader.Loaded loaded = Loader.load(folder, List.of("."), classPath());
            assertEquals(List.of(), List.copyOf(loaded.missing()), "packages");
            return new Checked(Report.of(loaded.project(), List.of(external)), files);
        } catch (UnreadableException problem) {
            throw new AssertionError(problem);
        } finally {
            deleted(folder);
        }
    }

    /**
     * Checks the members of a class that has a client, and a {@code WorkflowClient} called flows.
     */
    static Checked code(String members, String... external) {
        return files(Map.of("App.java", app(members)), external);
    }

    /** The first lines of a test that begin with "import" come before the class. */
    static String app(String members) {
        Map<Boolean, String> lines =
                members.lines()
                        .collect(
                                Collectors.partitioningBy(
                                        line -> line.startsWith("import "),
                                        Collectors.joining("\n", "", "\n")));
        return IMPORTS + lines.get(true) + CLIENT + lines.get(false) + "}\n";
    }

    static String classPath() {
        return LIBRARIES
                + System.getProperty("path.separator")
                + System.getProperty("java.class.path");
    }

    static Path written(Map<String, String> files) {
        try {
            Path folder = Files.createTempDirectory("flow-check");
            for (Map.Entry<String, String> each : files.entrySet()) {
                Path file = folder.resolve(each.getKey());
                Files.createDirectories(file.resolveSibling("."));
                Files.writeString(file, each.getValue());
            }
            return folder;
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    static void deleted(Path folder) {
        try (Stream<Path> all = Files.walk(folder)) {
            for (Path each : all.sorted((first, second) -> second.compareTo(first)).toList()) {
                Files.delete(each);
            }
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /** Compiles the stand-ins for other libraries, once for all tests. */
    private static Path compiled() {
        try (InputStream found = Checked.class.getResourceAsStream("libraries.txt")) {
            String text = new String(found.readAllBytes(), StandardCharsets.UTF_8);
            Map<String, String> files =
                    Stream.of(text.split("=== "))
                            .skip(1)
                            .collect(
                                    Collectors.toMap(
                                            each -> each.substring(0, each.indexOf('\n')),
                                            each -> each.substring(each.indexOf('\n') + 1)));
            Path folder = written(files);
            List<String> arguments =
                    new ArrayList<>(
                            List.of(
                                    "-proc:none",
                                    "-nowarn",
                                    "-cp",
                                    System.getProperty("java.class.path"),
                                    "-d",
                                    folder.toString()));
            files.keySet().forEach(each -> arguments.add(folder.resolve(each).toString()));
            int code =
                    ToolProvider.getSystemJavaCompiler()
                            .run(null, null, null, arguments.toArray(String[]::new));
            assertEquals(0, code, "the libraries for the tests");
            Runtime.getRuntime().addShutdownHook(new Thread(() -> deleted(folder)));
            return folder;
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    // What was found

    Report report() {
        return report;
    }

    /** Each message as "FLOW001 error charge". */
    List<String> found() {
        return report.diagnostics().stream()
                .map(
                        each ->
                                each.code()
                                        + " "
                                        + each.severity().text()
                                        + (each.state() == null ? "" : " " + each.state()))
                .toList();
    }

    Checked finds(String... messages) {
        assertEquals(List.of(messages), found(), report::asText);
        return this;
    }

    /** The one message there is. */
    Diagnostic only(String message) {
        finds(message);
        return report.diagnostics().get(0);
    }

    /** Checks where a state leads: "ship | failed". */
    Checked goes(String state, String ways) {
        List<String> found =
                report.workflows().stream()
                        .flatMap(each -> each.states().stream())
                        .filter(each -> each.state().equals(state))
                        .map(Report::ways)
                        .toList();
        assertEquals(List.of(ways.isEmpty() ? "" : " -> " + ways), found, report::asText);
        return this;
    }

    /** Checks how many places cannot be read. */
    Checked notChecked(int places) {
        assertEquals(places, report.unread().size(), report::asText);
        return this;
    }

    /** Checks that a message points to the line with some text. */
    void isAt(Diagnostic one, String text) {
        String line = files.get(one.file()).lines().skip(one.line() - 1L).findFirst().orElse("");
        assertTrue(line.contains(text), () -> "line " + one.line() + " is " + line);
    }

    static void contains(String text, String... parts) {
        for (String part : parts) {
            assertTrue(text.contains(part), () -> "\"" + part + "\" is not in \"" + text + "\"");
        }
    }

    static void lacks(String text, String... parts) {
        for (String part : parts) {
            assertTrue(!text.contains(part), () -> "\"" + part + "\" is in \"" + text + "\"");
        }
    }

    // Code that many tests need

    /** A workflow whose first state does what a test says. Its second state ends the Flow. */
    static String orders(String body, String... more) {
        return """
            static void main() throws Exception {
                Workflow orders = flows.workflow("order", "charge");
                orders.state("charge", ctx -> {
                    BODY
                });
                orders.state("ship", ctx -> Outcomes.complete(null));
                MORE
            }
            """
                .replace("BODY", body)
                .replace("MORE", String.join("\n", more));
    }

    /** A workflow with one state, "think", that does what a test says. */
    static String agent(String body, String... more) {
        return """
            static void main() throws Exception {
                Workflow agent = flows.workflow("agent", "think");
                agent.state("think", ctx -> {
                    BODY
                });
                MORE
            }
            """
                .replace("BODY", body)
                .replace("MORE", String.join("\n", more));
    }

    /** One more state of that workflow. */
    static String state(String name, String body) {
        return "agent.state(\"" + name + "\", ctx -> { " + body + " });";
    }
}
