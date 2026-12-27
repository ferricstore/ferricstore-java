package com.ferricstore.check;

import java.util.Map;
import java.util.function.Predicate;
import javax.lang.model.element.Element;
import javax.lang.model.element.TypeElement;

/**
 * What each parameter of the functions around a place was given. A class stands for the {@code
 * this} in its methods.
 */
final class Scope {
    private final Scope outer;
    private final Map<Element, Value> given;

    /** What is known around a function, and what its parameters are given. */
    Scope(Scope outer, Map<Element, Value> given) {
        this.outer = outer;
        this.given = given;
    }

    Scope outer() {
        return outer;
    }

    Map<Element, Value> given() {
        return given;
    }

    static Value lookup(Scope from, Element name) {
        for (Scope scope = from; scope != null; scope = scope.outer) {
            Value found = scope.given.get(name);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /** The {@code this} of a class that is one of these. */
    static Value lookupThis(Scope from, Predicate<TypeElement> isOne) {
        for (Scope scope = from; scope != null; scope = scope.outer) {
            for (Map.Entry<Element, Value> each : scope.given.entrySet()) {
                if (each.getKey() instanceof TypeElement type && isOne.test(type)) {
                    return each.getValue();
                }
            }
        }
        return null;
    }
}
