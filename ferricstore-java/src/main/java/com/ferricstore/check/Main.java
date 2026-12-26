package com.ferricstore.check;

import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Finds mistakes in workflow code before it runs: a state without a handler, an outcome that is not
 * returned, a Flow that never ends, a payment that a second try makes twice.
 *
 * <p>It reads the code and never runs it, and it needs no server. It needs a JDK, and the class
 * path of your project. With Maven, in the folder of your project:
 *
 * <pre>
 * mvn compile exec:java -Dexec.mainClass=com.ferricstore.check.Main
 * </pre>
 *
 * <p>All of it is in <a
 * href="https://github.com/ferricstore/ferricstore-java/blob/main/docs/check.md">Check a
 * workflow</a>.
 */
public final class Main {
    private static final int UNREADABLE = 2;
    private static final int MAX_MISSING = 3;

    private static final String USAGE =
            """
            usage: java -cp CLASSPATH com.ferricstore.check.Main [--json] [--external STATE]... [PATH]...

            Finds mistakes in FerricFlow workflow code. It reads the code and never runs it, and it needs
            no server. It shows each workflow: compare that with what you want it to do.

            A path is a Java file or a folder. Without one it reads src/main/java, or else this folder.
            Give it all the code of your program: a handler or signal in a file that it does not see is
            missing for it. Folders with tests, such as src/test, are not read.

              --json             write JSON, for programs
              --external STATE   a state that a signal or another program leaves; can be given more than once

            comments in the code:
              // flow: external          the state on this line is left by a signal or another program
              // flow: ignore FLOW003    do not tell this about this line

            exit code: 0 no errors (there may be warnings and recommendations), 1 errors,
                       2 a file that cannot be read, or that is no Java
            """;

    private Main() {}

    /**
     * Runs the command, and ends Java with its exit code when that is not 0.
     *
     * @param args folders and files, {@code --json} and {@code --external STATE}
     */
    public static void main(String[] args) {
        int code = run(List.of(args), System.out, System.err);
        if (code != 0) {
            System.exit(code);
        }
    }

    /**
     * Runs the command and gives back its exit code, for a test in your own project:
     *
     * <pre>{@code
     * import static org.junit.jupiter.api.Assertions.assertEquals;
     *
     * import com.ferricstore.check.Main;
     * import java.util.List;
     * import org.junit.jupiter.api.Test;
     *
     * class WorkflowsTest {
     *     @Test
     *     void haveNoMistakes() {
     *         int code = Main.run(List.of("src/main/java"), System.out, System.err);
     *         assertEquals(0, code);
     *     }
     * }
     * }</pre>
     *
     * @param arguments folders and files, {@code --json} and {@code --external STATE}
     * @param out gets the result
     * @param complaints gets what is wrong with the arguments or the files
     * @return 0 without errors, 1 with errors, 2 when something cannot be read
     */
    public static int run(List<String> arguments, PrintStream out, PrintStream complaints) {
        return run(Path.of(""), arguments, out, complaints);
    }

    static int run(Path here, List<String> arguments, PrintStream out, PrintStream complaints) {
        boolean isJson = false;
        List<String> external = new ArrayList<>();
        List<String> paths = new ArrayList<>();
        for (Iterator<String> rest = arguments.iterator(); rest.hasNext(); ) {
            String each = rest.next();
            if ("--help".equals(each) || "-h".equals(each)) {
                complaints.print(USAGE);
                return 0;
            } else if ("--json".equals(each)) {
                isJson = true;
            } else if ("--external".equals(each) && rest.hasNext()) {
                external.add(rest.next());
            } else if (each.startsWith("--external=")) {
                external.add(each.substring("--external=".length()));
            } else if (each.startsWith("-")) {
                complaints.print("cannot read the option " + each + "\n" + USAGE);
                return UNREADABLE;
            } else {
                paths.add(each);
            }
        }
        if (paths.isEmpty()) {
            paths.add(Files.isDirectory(here.resolve("src/main/java")) ? "src/main/java" : ".");
        }
        try {
            Loader.Loaded loaded = Loader.load(here, paths, Loader.classPath());
            Report report = Report.of(loaded.project(), external);
            out.print(isJson ? report.asJson() : report.asText());
            tellMissing(List.copyOf(loaded.missing()), complaints);
            return report.count(Severity.ERROR) > 0 ? 1 : 0;
        } catch (UnreadableException problem) {
            complaints.println(problem.getMessage());
            return UNREADABLE;
        }
    }

    private static void tellMissing(List<String> missing, PrintStream complaints) {
        if (!missing.isEmpty()) {
            String more = missing.size() > MAX_MISSING ? " and others" : "";
            String some =
                    String.join(", ", missing.subList(0, Math.min(MAX_MISSING, missing.size())));
            complaints.println(
                    "not in the class path: " + some + more + ". What they do is not checked");
        }
    }
}
