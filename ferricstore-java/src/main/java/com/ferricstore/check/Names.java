package com.ferricstore.check;

import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

/**
 * The texts that an expression may be.
 *
 * @param texts each of them once
 * @param sure {@code false} when it may be something else as well
 */
record Names(List<String> texts, boolean sure) {
    static Names only(String text) {
        return new Names(List.of(text), true);
    }

    String first() {
        return texts.get(0);
    }

    /** The text, when there is just one. */
    String one() {
        return texts.size() == 1 ? texts.get(0) : null;
    }

    Names map(UnaryOperator<String> change) {
        return new Names(texts.stream().map(change).distinct().toList(), sure);
    }

    /** {@code first + second}, or {@code null} when one of them cannot be read. */
    static Names joined(Names first, Names second) {
        if (first == null
                || second == null
                || first.texts.size() * second.texts.size() > Possible.MAX_VALUES) {
            return null;
        }
        List<String> all = new ArrayList<>();
        for (String begin : first.texts) {
            for (String end : second.texts) {
                all.add(begin + end);
            }
        }
        return new Names(all.stream().distinct().toList(), first.sure && second.sure);
    }

    /** One of several, and nobody knows which. */
    static Names either(List<Names> parts, boolean sure) {
        if (parts.isEmpty() || parts.contains(null)) {
            return null;
        }
        List<String> all = parts.stream().flatMap(each -> each.texts.stream()).distinct().toList();
        return new Names(all, sure && parts.stream().allMatch(Names::sure));
    }
}
