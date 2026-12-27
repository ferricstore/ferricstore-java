package com.ferricstore.check;

import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.util.JavacTask;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.StandardLocation;
import javax.tools.ToolProvider;

/** Reads the Java files of a project with the compiler. It writes and runs nothing. */
final class Loader {
    private static final Set<String> BUILT = Set.of("target", "build", "out", "bin");
    private static final String LIBRARY = "com.ferricstore.WorkflowClient";
    private static final String NO_PACKAGE = "compiler.err.doesnt.exist";
    private static final String TWICE = "compiler.err.duplicate.class";

    private final DiagnosticCollector<JavaFileObject> problems = new DiagnosticCollector<>();
    private final Path here;

    private Loader(Path here) {
        this.here = here.toAbsolutePath();
    }

    /**
     * The files that were read.
     *
     * @param missing the packages that are not in the class path
     */
    record Loaded(Project project, Set<String> missing) {}

    /**
     * Reads the files in some folders, and what they use from the class path.
     *
     * @param here the folder that the paths begin in
     * @throws UnreadableException when there is no such file, or it is no Java
     */
    static Loaded load(Path here, List<String> paths, String classPath) throws UnreadableException {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        if (compiler == null) {
            throw new UnreadableException(
                    "this Java has no compiler, which reads the code: use a JDK, not a JRE");
        }
        Loader loader = new Loader(here);
        List<Path> files = loader.filesIn(paths);
        try (StandardJavaFileManager manager =
                compiler.getStandardFileManager(
                        loader.problems, Locale.ROOT, StandardCharsets.UTF_8)) {
            return loader.read(compiler, manager, files, classPath);
        } catch (IOException error) {
            throw unreadable(error);
        }
    }

    private static UnreadableException unreadable(IOException error) {
        UnreadableException problem = new UnreadableException("cannot read " + error.getMessage());
        problem.initCause(error);
        return problem;
    }

    // Which files

    private List<Path> filesIn(List<String> paths) throws UnreadableException {
        Set<Path> found = new TreeSet<>();
        for (String each : paths) {
            Path path = here.resolve(each).normalize();
            if (Files.isDirectory(path)) {
                found.addAll(filesIn(path));
            } else if (Files.isRegularFile(path)) {
                found.add(path);
            } else {
                throw new UnreadableException("cannot read " + each + ": there is no such file");
            }
        }
        if (found.isEmpty()) {
            throw new UnreadableException("no Java files in " + String.join(", ", paths));
        }
        return List.copyOf(found);
    }

    private static List<Path> filesIn(Path folder) throws UnreadableException {
        List<Path> found = new ArrayList<>();
        try {
            Files.walkFileTree(
                    folder,
                    new SimpleFileVisitor<>() {
                        @Override
                        public FileVisitResult preVisitDirectory(
                                Path each, BasicFileAttributes about) {
                            return each.equals(folder) || isSource(each)
                                    ? FileVisitResult.CONTINUE
                                    : FileVisitResult.SKIP_SUBTREE;
                        }

                        @Override
                        public FileVisitResult visitFile(Path each, BasicFileAttributes about) {
                            String name = nameOf(each);
                            if (name.endsWith(".java") && !"module-info.java".equals(name)) {
                                found.add(each);
                            }
                            return FileVisitResult.CONTINUE;
                        }
                    });
        } catch (IOException error) {
            throw unreadable(error);
        }
        return found;
    }

    /** The last part of a path. The root of a disk has none. */
    private static String nameOf(Path path) {
        Path name = path == null ? null : path.getFileName();
        return name == null ? "" : name.toString();
    }

    /** Whether a folder may hold code of the program: not tests, and not what a build wrote. */
    private static boolean isSource(Path folder) {
        String name = nameOf(folder);
        boolean isTest =
                "src".equals(nameOf(folder.getParent()))
                        && name.toLowerCase(Locale.ROOT).contains("test");
        return !name.startsWith(".") && !isTest && !isBuilt(folder, name);
    }

    /** A package can be called {@code build} as well: there are no sources beside it. */
    private static boolean isBuilt(Path folder, String name) {
        return BUILT.contains(name) && Files.isDirectory(folder.resolveSibling("src"));
    }

    // Reading them

    private Loaded read(
            JavaCompiler compiler,
            StandardJavaFileManager manager,
            List<Path> files,
            String classPath)
            throws IOException, UnreadableException {
        manager.setLocationFromPaths(StandardLocation.CLASS_PATH, pathsIn(classPath));
        JavacTask task =
                (JavacTask)
                        compiler.getTask(
                                null,
                                manager,
                                problems,
                                List.of("-proc:none", "-implicit:none", "-Xmaxerrs", "100000"),
                                null,
                                manager.getJavaFileObjectsFromPaths(files));
        List<SourceFile> read = new ArrayList<>();
        for (CompilationUnitTree each : task.parse()) {
            read.add(sourceFile(each));
        }
        refuse(errors().findFirst().orElse(null));
        task.analyze();
        refuse(errors().filter(each -> TWICE.equals(each.getCode())).findFirst().orElse(null));
        if (task.getElements().getTypeElement(LIBRARY) == null && usesLibrary(read)) {
            throw new UnreadableException(
                    "ferricstore-java is not in the class path, so its calls are unknown: give the"
                            + " class path of your project");
        }
        return new Loaded(new Project(new Program(task, read)), missing());
    }

    private static List<Path> pathsIn(String classPath) {
        return Stream.of(classPath.split(System.getProperty("path.separator")))
                .filter(each -> !each.isBlank())
                .map(Path::of)
                .filter(Files::exists)
                .toList();
    }

    private SourceFile sourceFile(CompilationUnitTree unit) throws IOException {
        String text = unit.getSourceFile().getCharContent(true).toString();
        return new SourceFile(label(unit.getSourceFile()), unit, text, Comments.in(text));
    }

    private String label(JavaFileObject file) {
        Path path = Path.of(file.toUri());
        Path name = path.startsWith(here) ? here.relativize(path) : path;
        return name.toString().replace('\\', '/');
    }

    private static boolean usesLibrary(List<SourceFile> files) {
        return files.stream()
                .flatMap(each -> each.unit().getImports().stream())
                .anyMatch(
                        each ->
                                each.getQualifiedIdentifier()
                                        .toString()
                                        .startsWith("com.ferricstore."));
    }

    private Stream<Diagnostic<? extends JavaFileObject>> errors() {
        return problems.getDiagnostics().stream()
                .filter(each -> each.getKind() == Diagnostic.Kind.ERROR);
    }

    private void refuse(Diagnostic<? extends JavaFileObject> problem) throws UnreadableException {
        if (problem != null) {
            String where =
                    problem.getSource() == null
                            ? ""
                            : label(problem.getSource()) + ":" + problem.getLineNumber() + ": ";
            throw new UnreadableException(
                    where + problem.getMessage(Locale.ROOT).lines().findFirst().orElse(""));
        }
    }

    private Set<String> missing() {
        return errors().filter(each -> NO_PACKAGE.equals(each.getCode()))
                .map(each -> each.getMessage(Locale.ROOT))
                .map(each -> each.replaceAll("(?s)^package (\\S+) does not exist.*", "$1"))
                .collect(Collectors.toCollection(TreeSet::new));
    }

    /**
     * The class path of the program that runs this. A build tool that starts it inside of itself
     * gives the class path to a class loader, and not to Java.
     */
    static String classPath() {
        List<String> found = new ArrayList<>();
        for (ClassLoader each = Thread.currentThread().getContextClassLoader();
                each != null;
                each = each.getParent()) {
            if (each instanceof URLClassLoader loader) {
                Stream.of(loader.getURLs()).map(Loader::fileOf).forEach(found::add);
            }
        }
        found.add(System.getProperty("java.class.path", ""));
        return String.join(System.getProperty("path.separator"), found);
    }

    private static String fileOf(URL url) {
        try {
            URI uri = url.toURI();
            return "file".equals(uri.getScheme()) ? Path.of(uri).toString() : "";
        } catch (URISyntaxException error) {
            return "";
        }
    }
}
