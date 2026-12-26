package com.ferricstore.check;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;
import javax.lang.model.element.Element;

/**
 * Where the code of a handler can be: the states that its Flow may be in, and the decisions that
 * variables hold.
 *
 * @param states sorted, each of them once
 * @param held the decisions, by the variable
 */
record Point(List<String> states, Map<Element, List<Decision>> held) {
    static Point in(String state) {
        return new Point(List.of(state), Map.of());
    }

    Point moved(List<String> next) {
        return new Point(next.stream().distinct().sorted().toList(), held);
    }

    Point with(Element variable, List<Decision> decisions) {
        Map<Element, List<Decision>> next = new HashMap<>(held);
        next.put(variable, decisions);
        return new Point(states, next);
    }

    /** The same states, in a method that sees none of these variables. */
    Point alone() {
        return new Point(states, Map.of());
    }

    /** Where the code can be when several ways come together. {@code null} when none does. */
    static Point join(Collection<Point> points) {
        List<Point> reached = points.stream().filter(Objects::nonNull).distinct().toList();
        if (reached.size() < 2) {
            return reached.isEmpty() ? null : reached.get(0);
        }
        Map<Element, List<Decision>> held = new HashMap<>();
        for (Point each : reached) {
            each.held.forEach((name, decisions) -> held.merge(name, decisions, Point::union));
        }
        return new Point(
                reached.stream().flatMap(each -> each.states.stream()).distinct().sorted().toList(),
                held);
    }

    static Point join(Point first, Point second) {
        return join(Stream.of(first, second).filter(Objects::nonNull).toList());
    }

    static List<Decision> union(List<Decision> first, List<Decision> second) {
        return Stream.concat(first.stream(), second.stream()).distinct().toList();
    }
}
