package com.ferricstore.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Compiles every example a reader can copy, and follows every link between the guides. */
final class DocumentationExamplesTest {
    private static final Path ROOT = Path.of("..").toAbsolutePath().normalize();
    private static final Path NAMES =
            Path.of("src", "test", "resources", "documentation", "ExampleNames.java");
    private static final Pattern LINK =
            Pattern.compile("\\]\\((?!https?:)([^)#\\s]*)#?([^)\\s]*)\\)");
    private static final Pattern CODE_BLOCK = Pattern.compile("(?ms)^\\s*```.*?^\\s*```$");
    private static final Pattern HEADING = Pattern.compile("(?m)^#+ (.+)$");

    @TempDir private Path output;

    @Test
    void examplesInCommentsCompile() throws IOException {
        List<DocumentationExamples.Example> examples = new ArrayList<>();
        for (String module :
                List.of(
                        "ferricstore-java",
                        "ferricstore-spring-boot-starter",
                        "ferricstore-spring-statemachine")) {
            List<DocumentationExamples.Example> found =
                    DocumentationExamples.inJavadoc(ROOT.resolve(module).resolve("src/main/java"));
            assertTrue(!found.isEmpty(), () -> "no examples found in " + module);
            examples.addAll(found);
        }
        assertCompile(examples);
    }

    @Test
    void examplesInGuidesCompile() throws IOException {
        List<DocumentationExamples.Example> examples = new ArrayList<>();
        for (Path guide : guides()) {
            examples.addAll(DocumentationExamples.inMarkdown(guide));
        }
        assertTrue(examples.size() > guides().size(), "the guides have too few examples");
        assertCompile(examples);
    }

    @Test
    void brokenExampleIsReportedWithItsLine() throws IOException {
        Path guide = output.resolve("guide.md");
        Files.writeString(
                guide,
                """
                # Orders

                ```java
                String order = "order-1001";
                client.shipTo(order, 12);
                ```
                """);

        List<String> mistakes =
                DocumentationExamples.compile(
                        DocumentationExamples.inMarkdown(guide), NAMES, output);

        assertEquals(1, mistakes.size());
        assertTrue(mistakes.get(0).startsWith(guide + ":5: "), mistakes.get(0));
        assertTrue(mistakes.get(0).contains("shipTo"), mistakes.get(0));
    }

    @Test
    void linksBetweenGuidesWork() throws IOException {
        List<String> broken = new ArrayList<>();
        for (Path guide : guides()) {
            String text = CODE_BLOCK.matcher(Files.readString(guide)).replaceAll("");
            Matcher link = LINK.matcher(text);
            while (link.find()) {
                Path target =
                        link.group(1).isEmpty()
                                ? guide
                                : guide.resolveSibling(link.group(1)).normalize();
                if (!Files.exists(target) || !hasHeading(target, link.group(2))) {
                    broken.add(ROOT.relativize(guide) + ": " + link.group());
                }
            }
        }
        assertEquals(List.of(), broken);
    }

    /** Returns the front page and every guide, without the generated API pages. */
    static List<Path> guides() {
        List<Path> guides = new ArrayList<>();
        guides.add(ROOT.resolve("README.md"));
        guides.add(ROOT.resolve("CONTRIBUTING.md"));
        for (Path guide : DocumentationExamples.files(ROOT.resolve("docs"), ".md")) {
            if (!guide.startsWith(ROOT.resolve("docs").resolve("api"))) {
                guides.add(guide);
            }
        }
        return guides;
    }

    private void assertCompile(List<DocumentationExamples.Example> examples) throws IOException {
        List<String> mistakes = DocumentationExamples.compile(examples, NAMES, output);
        assertEquals(List.of(), mistakes, () -> String.join("\n", mistakes));
    }

    private static boolean hasHeading(Path file, String anchor) throws IOException {
        if (anchor.isEmpty()) {
            return true;
        }
        String text = CODE_BLOCK.matcher(Files.readString(file)).replaceAll("");
        return HEADING.matcher(text)
                .results()
                .map(heading -> heading.group(1).toLowerCase(Locale.ROOT))
                .map(heading -> heading.replaceAll("[^\\p{L}\\p{N}_ -]", "").replace(' ', '-'))
                .anyMatch(anchor::equals);
    }
}
