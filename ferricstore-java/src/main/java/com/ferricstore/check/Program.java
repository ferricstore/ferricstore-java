package com.ferricstore.check;

import com.sun.source.tree.BlockTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.Tree;
import com.sun.source.util.JavacTask;
import com.sun.source.util.SourcePositions;
import com.sun.source.util.TreePath;
import com.sun.source.util.TreeScanner;
import com.sun.source.util.Trees;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.Elements;
import javax.lang.model.util.Types;

/** The project as the compiler reads it: every piece of code, and what the names in it mean. */
final class Program {
    private static final Pattern SPACE = Pattern.compile("\\s+");

    private final List<SourceFile> files = new ArrayList<>();
    private final Map<CompilationUnitTree, SourceFile> byUnit = new HashMap<>();
    private final Map<Tree, TreePath> paths = new IdentityHashMap<>();
    private final Map<ExecutableElement, MethodTree> methods = new LinkedHashMap<>();
    private final Map<TypeElement, ClassTree> classes = new LinkedHashMap<>();
    private final Trees trees;
    private final Elements elements;
    private final Types types;

    Program(JavacTask task, List<SourceFile> files) {
        trees = Trees.instance(task);
        elements = task.getElements();
        types = task.getTypes();
        Reader reader = new Reader();
        for (SourceFile file : files) {
            this.files.add(file);
            byUnit.put(file.unit(), file);
            reader.scan(file.unit(), null);
        }
    }

    List<SourceFile> files() {
        return files;
    }

    Map<ExecutableElement, MethodTree> methods() {
        return methods;
    }

    Map<TypeElement, ClassTree> classes() {
        return classes;
    }

    Elements elements() {
        return elements;
    }

    Types types() {
        return types;
    }

    // What a name means

    /** The variable, method or class that some code names, or {@code null}. */
    Element element(Tree node) {
        TreePath path = paths.get(node);
        return path == null ? null : trees.getElement(path);
    }

    /** The variable or the field that an expression names, or {@code null}. */
    VariableElement variable(Tree node) {
        Tree inner = Syntax.bare(node);
        boolean isName =
                inner != null
                        && (inner.getKind() == Tree.Kind.IDENTIFIER
                                || inner.getKind() == Tree.Kind.MEMBER_SELECT
                                || inner.getKind() == Tree.Kind.VARIABLE);
        return isName && element(inner) instanceof VariableElement found ? found : null;
    }

    /** The method or constructor that a call or a method reference is for, or {@code null}. */
    ExecutableElement method(Tree node) {
        return element(node) instanceof ExecutableElement found ? found : null;
    }

    /** The type of an expression, or {@code null}. */
    TypeMirror type(Tree node) {
        TreePath path = paths.get(node);
        return path == null ? null : trees.getTypeMirror(path);
    }

    /** The class or interface of an expression, or {@code null} for a number and the like. */
    TypeElement classOf(Tree node) {
        return classOf(node instanceof ClassTree ? asType(element(node)) : type(node));
    }

    /** Whether the compiler does not find the type of an expression. */
    boolean isUnknown(Tree node) {
        TypeMirror type = type(node);
        return type != null && type.getKind() == TypeKind.ERROR;
    }

    static TypeElement classOf(TypeMirror type) {
        return type instanceof DeclaredType declared
                        && type.getKind() == TypeKind.DECLARED
                        && declared.asElement() instanceof TypeElement found
                ? found
                : null;
    }

    private static TypeMirror asType(Element element) {
        return element == null ? null : element.asType();
    }

    /** The class that has this method or field. */
    static TypeElement ownerOf(Element member) {
        return member.getEnclosingElement() instanceof TypeElement owner ? owner : null;
    }

    /** {@code java.lang.Math.random}, whatever the call looks like. */
    static String nameOf(ExecutableElement method) {
        TypeElement owner = ownerOf(method);
        return (owner == null ? "" : owner.getQualifiedName().toString())
                + "."
                + (owner != null && method.getSimpleName().contentEquals("<init>")
                        ? "new"
                        : method.getSimpleName().toString());
    }

    boolean isSubclass(TypeElement type, TypeElement of) {
        return types.isSubtype(types.erasure(type.asType()), types.erasure(of.asType()));
    }

    // Where code is

    Tree parent(Tree node) {
        TreePath path = paths.get(node);
        return path == null || path.getParentPath() == null ? null : path.getParentPath().getLeaf();
    }

    /** What a piece of code is in, from the inside to the outside, without itself. */
    List<Tree> around(Tree node) {
        List<Tree> found = new ArrayList<>();
        for (Tree parent = parent(node); parent != null; parent = parent(parent)) {
            found.add(parent);
        }
        return found;
    }

    boolean isIn(Tree node, Tree root) {
        for (Tree inside = node; inside != null; inside = parent(inside)) {
            if (inside.equals(root)) {
                return true;
            }
        }
        return false;
    }

    /** The class around some code. */
    TypeElement classAround(Tree node) {
        for (Tree parent : around(node)) {
            if (parent instanceof ClassTree && element(parent) instanceof TypeElement found) {
                return found;
            }
        }
        return null;
    }

    SourceFile fileOf(Tree node) {
        return byUnit.get(paths.get(node).getCompilationUnit());
    }

    long begin(Tree node) {
        return trees.getSourcePositions().getStartPosition(unit(node), node);
    }

    /** Where it ends. Code that only the compiler wrote has no end. */
    long end(Tree node) {
        return Math.max(trees.getSourcePositions().getEndPosition(unit(node), node), begin(node));
    }

    private CompilationUnitTree unit(Tree node) {
        return paths.get(node).getCompilationUnit();
    }

    Place place(Tree node) {
        long at = begin(node);
        if (node instanceof MethodInvocationTree call
                && call.getMethodSelect() instanceof MemberSelectTree select) {
            at = end(select) - select.getIdentifier().length();
        }
        return new Place(fileOf(node), node, at, end(node));
    }

    /** The place of a handler: a comment on the line of its first brace is about it. */
    Place placeOfHandler(Tree node, Tree function) {
        Place place = place(node);
        Tree body =
                function instanceof LambdaExpressionTree lambda
                        ? lambda.getBody()
                        : ((MethodTree) function).getBody();
        boolean isHere = body instanceof BlockTree && isIn(body, node);
        return isHere ? new Place(place.file(), node, place.at(), begin(body)) : place;
    }

    /** How some code is written, on one line. */
    String code(Tree node) {
        SourceFile file = fileOf(node);
        SourcePositions positions = trees.getSourcePositions();
        int begin = (int) positions.getStartPosition(file.unit(), node);
        int end = (int) positions.getEndPosition(file.unit(), node);
        String written =
                begin < 0 || end < begin ? node.toString() : file.text().substring(begin, end);
        return SPACE.matcher(written).replaceAll(" ");
    }

    /** Notes where each piece of code is, and which methods and classes there are. */
    private final class Reader extends TreeScanner<Void, Void> {
        private TreePath path;

        @Override
        public Void scan(Tree node, Void nothing) {
            if (node == null) {
                return null;
            }
            TreePath before = path;
            path =
                    before == null
                            ? new TreePath((CompilationUnitTree) node)
                            : new TreePath(before, node);
            paths.put(node, path);
            super.scan(node, nothing);
            path = before;
            return null;
        }

        @Override
        public Void visitMethod(MethodTree node, Void nothing) {
            if (trees.getElement(path) instanceof ExecutableElement method) {
                methods.put(method, node);
            }
            return super.visitMethod(node, nothing);
        }

        @Override
        public Void visitClass(ClassTree node, Void nothing) {
            if (trees.getElement(path) instanceof TypeElement type) {
                classes.put(type, node);
            }
            return super.visitClass(node, nothing);
        }
    }
}
