package com.ferricstore.examples;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;

/**
 * Finds the Java examples in Javadoc comments and Markdown files, and compiles them.
 *
 * <p>An example with its own imports is compiled as it is, because a reader copies it as it is. A
 * shorter one gets common imports and the names in {@code documentation/ExampleNames.java}, such as
 * {@code client}, and is put in a method or a class where it needs one.
 */
final class DocumentationExamples {
    private static final String PACKAGE_PREFIX = "documentation.example";
    private static final String IMPORTS =
            "import com.ferricstore.*; import com.ferricstore.Queue; import com.ferricstore.spring.*;"
                    + " import com.ferricstore.spring.statemachine.*;"
                    + " import com.fasterxml.jackson.databind.*; import java.net.http.*;"
                    + " import java.nio.charset.StandardCharsets; import java.nio.file.*;"
                    + " import java.time.*; import java.util.*; import java.util.concurrent.*;"
                    + " import java.util.concurrent.atomic.*; import java.util.concurrent.locks.*;"
                    + " import javax.net.ssl.*;"
                    + " import org.junit.jupiter.api.Test;"
                    + " import static org.junit.jupiter.api.Assertions.*;"
                    + " import org.springframework.context.annotation.*;"
                    + " import org.springframework.messaging.*;"
                    + " import org.springframework.statemachine.action.*;"
                    + " import org.springframework.statemachine.config.*;"
                    + " import org.springframework.statemachine.guard.*;"
                    + " import org.springframework.stereotype.*;"
                    + " import static documentation.ExampleNames.*;";
    private static final Pattern IMPORT = Pattern.compile("(?m)^import ");
    private static final Pattern TYPE =
            Pattern.compile(
                    "(?m)^(?:public |final |abstract |sealed )*(?:class|record|interface|enum) (\\w+)");
    private static final Pattern MEMBER =
            Pattern.compile(
                    "\\A(?:\\s|//.*\\n)*(?:@\\w+|public |private |protected |static |void )");

    private DocumentationExamples() {}

    /** Reads the {@code <pre>{@code ...}</pre>} blocks of every Java file below a directory. */
    static List<Example> inJavadoc(Path sources) {
        List<Example> examples = new ArrayList<>();
        for (Path file : files(sources, ".java")) {
            collect(examples, file, "<pre>{@code", "}</pre>", "^\\s*\\* ?");
        }
        return examples;
    }

    /** Reads the {@code java} code blocks of a Markdown file. */
    static List<Example> inMarkdown(Path file) {
        List<Example> examples = new ArrayList<>();
        collect(examples, file, "```java", "```", "^");
        return examples;
    }

    /** Lists the files below a directory whose name has the given ending, in a fixed order. */
    static List<Path> files(Path directory, String ending) {
        try (Stream<Path> found = Files.walk(directory)) {
            return found.filter(path -> path.toString().endsWith(ending)).sorted().toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Compiles the examples into a directory.
     *
     * @return one line per mistake, with the file and line of the example; empty when all compile
     */
    static List<String> compile(List<Example> examples, Path names, Path output)
            throws IOException {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        DiagnosticCollector<JavaFileObject> found = new DiagnosticCollector<>();
        Map<String, Example> byPath = new TreeMap<>();
        List<JavaFileObject> units = new ArrayList<>();
        units.add(new Source("documentation/ExampleNames.java", Files.readString(names)));
        for (int index = 0; index < examples.size(); index++) {
            Example example = examples.get(index);
            Source source = example.source(index);
            byPath.put(source.toUri().getPath(), example);
            units.add(source);
        }
        List<String> options =
                List.of(
                        "--release",
                        "17",
                        "-proc:none",
                        "-Xmaxerrs",
                        "10000",
                        "-d",
                        output.toString(),
                        "-classpath",
                        System.getProperty("java.class.path"));
        try (StandardJavaFileManager files =
                compiler.getStandardFileManager(found, Locale.ROOT, StandardCharsets.UTF_8)) {
            compiler.getTask(null, files, found, options, null, units).call();
        }
        return found.getDiagnostics().stream()
                .filter(diagnostic -> diagnostic.getKind() == Diagnostic.Kind.ERROR)
                .map(diagnostic -> describe(diagnostic, byPath))
                .toList();
    }

    private static String describe(
            Diagnostic<? extends JavaFileObject> diagnostic, Map<String, Example> byPath) {
        String message = diagnostic.getMessage(Locale.ROOT).replace('\n', ' ');
        JavaFileObject source = diagnostic.getSource();
        Example example = source == null ? null : byPath.get(source.toUri().getPath());
        if (example == null) {
            return message;
        }
        long line = example.line() + Math.max(0, diagnostic.getLineNumber() - 2);
        return example.file() + ":" + line + ": " + message;
    }

    private static void collect(
            List<Example> examples, Path file, String start, String end, String margin) {
        List<String> lines;
        try {
            lines = Files.readAllLines(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        Pattern prefix = Pattern.compile(margin);
        StringBuilder code = new StringBuilder();
        int first = 0; // the line of the open example, or 0 between two examples
        for (int index = 0; index < lines.size(); index++) {
            String line = prefix.matcher(lines.get(index)).replaceFirst("");
            if (first == 0 && line.stripTrailing().equals(start)) {
                first = index + 2;
            } else if (first != 0 && line.stripTrailing().equals(end)) {
                examples.add(new Example(file, first, code.toString()));
                code.setLength(0);
                first = 0;
            } else if (first != 0) {
                code.append(line).append('\n');
            }
        }
        if (first != 0) {
            throw new IllegalStateException(file + ":" + first + ": the example has no end");
        }
    }

    /**
     * One example as the reader sees it.
     *
     * @param file where it is written
     * @param line the line of its first line of code
     * @param code the code without comment stars
     */
    record Example(Path file, int line, String code) {
        /** Returns the package this example is compiled in, so that no two examples can clash. */
        static String packageName(int index) {
            return PACKAGE_PREFIX + index;
        }

        /** Tells whether the example is a whole program that can be copied into a file. */
        boolean isProgram() {
            return IMPORT.matcher(code).find();
        }

        /** Tells whether the example is a few statements, which can be run as a method. */
        boolean isStatements() {
            return !isProgram() && !TYPE.matcher(code).find() && !MEMBER.matcher(code).find();
        }

        /** Returns the name of the class to load after compiling. */
        String className() {
            Matcher type = TYPE.matcher(code);
            return isStatements() || !type.find() ? "Example" : publicType(type);
        }

        Source source(int index) {
            String header = "package " + packageName(index) + ";";
            String text;
            if (isProgram()) {
                text = header + "\n" + code;
            } else if (isStatements()) {
                text =
                        header
                                + IMPORTS
                                + "public final class Example {"
                                + " public static void run() throws Exception {\n"
                                + code
                                + "}}\n";
            } else if (TYPE.matcher(code).find()) {
                text = header + IMPORTS + "\n" + code;
            } else {
                text = header + IMPORTS + "public class Example {\n" + code + "}\n";
            }
            return new Source(
                    packageName(index).replace('.', '/') + "/" + className() + ".java", text);
        }

        private static String publicType(Matcher type) {
            String name = type.group(1);
            do {
                if (type.group().startsWith("public ")) {
                    return type.group(1);
                }
            } while (type.find());
            return name;
        }
    }

    private static final class Source extends SimpleJavaFileObject {
        private final String text;

        Source(String path, String text) {
            super(URI.create("string:///" + path), Kind.SOURCE);
            this.text = text;
        }

        @Override
        public CharSequence getCharContent(boolean ignoreEncodingErrors) {
            return text;
        }
    }
}
