package com.ferricstore.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.QueueClient;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;

/**
 * Runs the complete programs of the guides, each as a process of its own, against a real
 * ferricstore2 node.
 *
 * <p>With {@code FERRICSTORE_BINARY} it starts that ferricstore2 node. With {@code
 * FERRICSTORE_INTEGRATION=1} it uses the ferricstore2 server at {@code FERRICSTORE_URL}, which must
 * not have the Flows of an earlier run.
 */
final class DocumentationProgramsTest {
    private static final String DOCUMENTED_URL = "ferric://127.0.0.1:6388";
    private static final Path NAMES =
            Path.of("src", "test", "resources", "documentation", "ExampleNames.java");

    /** What each program prints when it did what its guide says. */
    private static final Map<String, String> PRINTS =
            Map.ofEntries(
                    Map.entry("Welcome", "sending a mail: {to=ann@example.com}"),
                    Map.entry("Mails", "\nfailed\n"),
                    Map.entry("Mailer", "sending program-"),
                    Map.entry("OneOrder", "completed"),
                    Map.entry("Photos", "3 photos resized"),
                    Map.entry("Orders", "packing order-2001, {receipt=receipt for order-2001}"),
                    Map.entry("PartnerSync", "completed=1"),
                    Map.entry("Contracts", "filing: Contract for Ann"),
                    Map.entry("PhotoSizes", "completed"),
                    Map.entry("Payments", "1 order packed"),
                    Map.entry("Reports", "making {report=sales}"),
                    Map.entry("Answers", "250 tokens used"),
                    Map.entry("LiveThumbnails", "making thumbnail-2"),
                    Map.entry("OrderSearch", "search-order-3 is paid"),
                    Map.entry("WhatHappened", "completed -> completed"),
                    Map.entry("Connect", "PONG"),
                    Map.entry("LookAtAFlow", "send-email in state completed"),
                    Map.entry("MailService", "WorkerDrainResult["),
                    Map.entry("EmbeddedFlows", "queued"),
                    Map.entry("MailApplication", "sending a mail: "),
                    Map.entry("OrderApplication", "order-6002 is failed"));

    /** Services that go on until they are stopped. */
    private static final List<String> SERVICES =
            List.of("Mailer", "MailService", "MailApplication");

    @TempDir private Path directory;

    @Test
    void programsInGuidesRun() throws IOException, InterruptedException {
        String binary = System.getenv("FERRICSTORE_BINARY");
        assumeTrue(
                binary != null || "1".equals(System.getenv("FERRICSTORE_INTEGRATION")),
                "set FERRICSTORE_BINARY or FERRICSTORE_INTEGRATION=1 to run the documented programs");
        if (binary == null) {
            runAll(
                    System.getenv().getOrDefault("FERRICSTORE_URL", DOCUMENTED_URL),
                    List.of("EmbeddedFlows"));
            return;
        }
        Process node =
                new ProcessBuilder(
                                binary,
                                "--port",
                                "0",
                                "--data-dir",
                                directory.resolve("flows").toString(),
                                "--stop-with-stdin",
                                "true")
                        .redirectError(ProcessBuilder.Redirect.DISCARD)
                        .start();
        // The node stops when its input is closed.
        try (OutputStream input = node.getOutputStream();
                BufferedReader output = node.inputReader()) {
            input.flush();
            String port = output.readLine().replaceFirst("^READY port=(\\d+).*", "$1");
            runAll("ferric://127.0.0.1:" + port, List.of());
        } finally {
            node.waitFor();
        }
    }

    /** A reader copies the class, and puts the other tests of the page into it. */
    @Test
    void testsInTheGuideToTestingPass() throws IOException, ReflectiveOperationException {
        assumeTrue(
                System.getenv("FERRICSTORE_BINARY") != null,
                "set FERRICSTORE_BINARY to run the documented tests");
        Path guide = Path.of("..", "docs", "testing.md");
        List<DocumentationExamples.Example> examples = DocumentationExamples.inMarkdown(guide);
        DocumentationExamples.Example file = examples.get(0);
        StringBuilder code = new StringBuilder(file.code().stripTrailing());
        code.setLength(code.length() - 1); // the end of the class
        examples.stream()
                .skip(1)
                .filter(example -> example.code().startsWith("@Test"))
                .forEach(example -> code.append('\n').append(example.code()));
        DocumentationExamples.Example tests =
                new DocumentationExamples.Example(
                        guide, file.line(), code.append("}\n").toString());
        assertEquals(List.of(), DocumentationExamples.compile(List.of(tests), NAMES, directory));

        SummaryGeneratingListener told = new SummaryGeneratingListener();
        try (URLClassLoader classes = new URLClassLoader(new URL[] {directory.toUri().toURL()})) {
            String name = DocumentationExamples.Example.packageName(0) + ".OrdersTest";
            LauncherFactory.create()
                    .execute(
                            LauncherDiscoveryRequestBuilder.request()
                                    .selectors(selectClass(classes.loadClass(name)))
                                    .build(),
                            told);
        }
        StringWriter failures = new StringWriter();
        told.getSummary().printFailuresTo(new PrintWriter(failures));
        assertEquals("", failures.toString());
        assertEquals(
                code.toString().split("@Test\\b", -1).length - 1,
                told.getSummary().getTestsSucceededCount());
    }

    private void runAll(String url, List<String> unsupported)
            throws IOException, InterruptedException {
        List<DocumentationExamples.Example> programs = new ArrayList<>();
        for (Path guide : DocumentationExamplesTest.guides()) {
            for (DocumentationExamples.Example example : DocumentationExamples.inMarkdown(guide)) {
                if (example.code().contains(" void main(String[] args)")) {
                    programs.add(
                            new DocumentationExamples.Example(
                                    example.file(),
                                    example.line(),
                                    example.code().replace(DOCUMENTED_URL, url)));
                }
            }
        }
        assertEquals(List.of(), DocumentationExamples.compile(programs, NAMES, directory));
        assertEquals(
                PRINTS.keySet().stream().sorted().toList(),
                programs.stream().map(DocumentationExamples.Example::className).sorted().toList());

        List<String> failures = new ArrayList<>();
        for (int index = 0; index < programs.size(); index++) {
            String name = programs.get(index).className();
            if (!unsupported.contains(name)) {
                String printed = run(DocumentationExamples.Example.packageName(index), name, url);
                if (!printed.contains(PRINTS.get(name))) {
                    failures.add(programs.get(index).file() + ", " + name + ":\n" + printed);
                }
            }
        }
        assertTrue(failures.isEmpty(), () -> String.join("\n", failures));
    }

    private String run(String packageName, String name, String url)
            throws IOException, InterruptedException {
        boolean service = SERVICES.contains(name);
        if (service) {
            enqueueMail(url);
        }
        ProcessBuilder builder =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        directory + File.pathSeparator + System.getProperty("java.class.path"),
                        packageName + "." + name);
        builder.environment().put("FERRICSTORE_URL", url);
        builder.environment().put("FERRICSTORE_CODEC", "JSON");
        Process program = builder.redirectErrorStream(true).start();
        CompletableFuture.delayedExecutor(60, TimeUnit.SECONDS).execute(program::destroyForcibly);
        StringBuilder printed = new StringBuilder("\n");
        try (BufferedReader output = program.inputReader()) {
            for (String line = output.readLine(); line != null; line = output.readLine()) {
                printed.append(line).append('\n');
                if (service && line.contains("sending ")) {
                    program.toHandle().destroy(); // asks it to stop, as a deploy does
                }
            }
        }
        int exit = program.waitFor();
        return service || exit == 0 ? printed.toString() : "exit code " + exit + printed;
    }

    private static void enqueueMail(String url) {
        try (FerricStoreClient client = FerricStoreClient.connect(url, new JsonCodec())) {
            new QueueClient(client)
                    .queue("send-email")
                    .enqueue("program-" + UUID.randomUUID(), Map.of("to", "ann@example.com"));
        }
    }
}
