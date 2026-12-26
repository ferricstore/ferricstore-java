package com.ferricstore.check;

import com.sun.source.tree.Tree;

/**
 * A method of the project or a lambda in it, with what its parameters are given.
 *
 * @param node the {@code MethodTree} or the {@code LambdaExpressionTree}
 * @param scope what is known there
 */
record Function(Tree node, Scope scope) {}
