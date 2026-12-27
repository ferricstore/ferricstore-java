package com.ferricstore.check;

import com.sun.source.tree.Tree;

/**
 * Something that a call sends with a name, such as a header.
 *
 * @param at the code that gives it
 */
record Key(String name, Value value, Tree at) {}
