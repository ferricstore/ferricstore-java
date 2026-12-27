package com.ferricstore.check;

import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.BlockTree;
import com.sun.source.tree.BreakTree;
import com.sun.source.tree.CaseTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.ContinueTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.IdentifierTree;
import com.sun.source.tree.LambdaExpressionTree;
import com.sun.source.tree.LiteralTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.ParenthesizedTree;
import com.sun.source.tree.ReturnTree;
import com.sun.source.tree.StatementTree;
import com.sun.source.tree.SwitchExpressionTree;
import com.sun.source.tree.ThrowTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.TypeCastTree;
import com.sun.source.tree.VariableTree;
import com.sun.source.tree.YieldTree;
import com.sun.source.util.TreeScanner;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** Questions about code that need nothing but the code itself. */
final class Syntax {
    private Syntax() {}

    /** An expression without the brackets and casts around it. */
    static Tree bare(Tree node) {
        Tree inner = node;
        while (true) {
            if (inner instanceof ParenthesizedTree brackets) {
                inner = brackets.getExpression();
            } else if (inner instanceof TypeCastTree cast) {
                inner = cast.getExpression();
            } else {
                return inner;
            }
        }
    }

    /** What a method is called on, or {@code null} when nothing is written before it. */
    static ExpressionTree receiver(Tree call) {
        return call instanceof MethodInvocationTree made
                        && made.getMethodSelect() instanceof MemberSelectTree select
                ? select.getExpression()
                : null;
    }

    static List<? extends ExpressionTree> arguments(Tree call) {
        if (call instanceof MethodInvocationTree made) {
            return made.getArguments();
        }
        return call instanceof NewClassTree made ? made.getArguments() : List.of();
    }

    static ExpressionTree argument(Tree call, int place) {
        List<? extends ExpressionTree> given = arguments(call);
        return place >= 0 && place < given.size() ? given.get(place) : null;
    }

    static boolean isNull(Tree node) {
        return node != null && node.getKind() == Tree.Kind.NULL_LITERAL;
    }

    static boolean isTrue(Tree node) {
        return bare(node) instanceof LiteralTree literal && Boolean.TRUE.equals(literal.getValue());
    }

    /** Whether an expression is {@code this} or {@code super}, also {@code Orders.this}. */
    static boolean isThis(Tree node) {
        return node instanceof IdentifierTree name
                        && (name.getName().contentEquals("this")
                                || name.getName().contentEquals("super"))
                || node instanceof MemberSelectTree select
                        && (select.getIdentifier().contentEquals("this")
                                || select.getIdentifier().contentEquals("super"));
    }

    /** {@code super}, and {@code Shop.super} for a method of an interface. */
    static boolean isSuper(Tree node) {
        return node instanceof IdentifierTree name && name.getName().contentEquals("super")
                || node instanceof MemberSelectTree select
                        && select.getIdentifier().contentEquals("super");
    }

    static List<? extends VariableTree> parametersOf(Tree function) {
        return function instanceof LambdaExpressionTree lambda
                ? lambda.getParameters()
                : ((MethodTree) function).getParameters();
    }

    static Tree bodyOf(Tree function) {
        return function instanceof LambdaExpressionTree lambda
                ? lambda.getBody()
                : ((MethodTree) function).getBody();
    }

    /** What a function returns, without what functions in it return. */
    static List<ExpressionTree> returned(Tree function) {
        Tree body = bodyOf(function);
        List<ExpressionTree> found = new ArrayList<>();
        if (body instanceof ExpressionTree answer) {
            found.add(answer);
        } else {
            new Inside() {
                @Override
                public Void visitReturn(ReturnTree node, Void nothing) {
                    found.add(node.getExpression());
                    return super.visitReturn(node, nothing);
                }
            }.scan(body, null);
        }
        return found;
    }

    /** What {@code switch} gives, for one that is a value. */
    static List<ExpressionTree> resultsOf(SwitchExpressionTree node) {
        List<ExpressionTree> found = new ArrayList<>();
        Inside yields =
                new Inside() {
                    @Override
                    public Void visitYield(YieldTree yield, Void nothing) {
                        found.add(yield.getValue());
                        return super.visitYield(yield, nothing);
                    }

                    @Override
                    public Void visitSwitchExpression(SwitchExpressionTree inner, Void nothing) {
                        return null;
                    }
                };
        for (CaseTree each : node.getCases()) {
            if (each.getBody() instanceof ExpressionTree value) {
                found.add(value);
            } else {
                yields.scan(each.getBody(), null);
                yields.scan(each.getStatements(), null);
            }
        }
        return found;
    }

    /** Goes through all code in a piece of code, also in functions and classes in it. */
    static void walk(Tree root, Consumer<Tree> visitor) {
        new TreeScanner<Void, Void>() {
            @Override
            public Void scan(Tree node, Void nothing) {
                if (node != null) {
                    visitor.accept(node);
                }
                return super.scan(node, nothing);
            }
        }.scan(root, null);
    }

    /** The parts of a piece of code, one level down. */
    static List<Tree> partsOf(Tree root) {
        List<Tree> found = new ArrayList<>();
        new TreeScanner<Void, Void>() {
            private boolean isInside;

            @Override
            public Void scan(Tree node, Void nothing) {
                if (node == null) {
                    return null;
                }
                if (isInside) {
                    found.add(node);
                    return null;
                }
                isInside = true;
                return super.scan(node, nothing);
            }
        }.scan(root, null);
        return found;
    }

    /** Whether the code after a statement is reached only from elsewhere. */
    static boolean leaves(Tree node) {
        if (node instanceof BlockTree block) {
            List<? extends StatementTree> lines = block.getStatements();
            return !lines.isEmpty() && leaves(lines.get(lines.size() - 1));
        }
        return node instanceof ReturnTree
                || node instanceof ThrowTree
                || node instanceof BreakTree
                || node instanceof ContinueTree
                || node instanceof YieldTree;
    }

    /** The expression that a variable gets where it is assigned or declared. */
    static Tree given(Tree node) {
        if (node instanceof VariableTree declared) {
            return declared.getInitializer();
        }
        return node instanceof AssignmentTree assigned ? assigned.getExpression() : null;
    }

    /** Goes through a function, but not into functions and classes in it. */
    static class Inside extends TreeScanner<Void, Void> {
        @Override
        public Void visitLambdaExpression(LambdaExpressionTree node, Void nothing) {
            return null;
        }

        @Override
        public Void visitClass(ClassTree node, Void nothing) {
            return null;
        }
    }
}
