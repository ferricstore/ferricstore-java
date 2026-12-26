package com.ferricstore.check;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Collects what the rules find, except for what a comment tells to ignore. */
final class Results {
    static final Set<String> CODES =
            Set.of(
                    "FLOW000", "FLOW001", "FLOW002", "FLOW003", "FLOW004", "FLOW005", "FLOW006",
                    "FLOW007", "FLOW101", "FLOW102", "FLOW103");

    private static final Pattern IGNORE =
            Pattern.compile("^ignore\\s+(FLOW\\d{3}(?:\\s*,\\s*FLOW\\d{3})*)\\b");
    private static final Pattern EXTERNAL = Pattern.compile("^external\\b");
    private static final Pattern COMMA = Pattern.compile("\\s*,\\s*");
    private static final Pattern FIRST_WORD = Pattern.compile("^\\w*");

    /** How much a word is like one of ours when it is a mistake in writing it. */
    private static final double IS_MEANT = 0.7;

    private final List<Diagnostic> all = new ArrayList<>();
    private final Set<Key> found = new HashSet<>();
    private final Set<Key> ignored = new HashSet<>();

    /** Two messages with the same of these are one. */
    private record Key(String code, String file, int line, String state, String message) {}

    void add(
            String code, Severity severity, Place place, String workflow, String state, Said said) {
        Key key = new Key(code, place.file().label(), place.line(), state, said.message());
        if (commentsAt(place).stream().anyMatch(each -> ignoredIn(each).contains(code))) {
            ignored.add(key);
        } else if (found.add(key)) {
            all.add(new Diagnostic(code, severity, key.file(), key.line(), workflow, state, said));
        }
    }

    /** What was found, as it is in the files. */
    List<Diagnostic> all() {
        return all.stream()
                .sorted(
                        Comparator.comparing(Diagnostic::file)
                                .thenComparingInt(Diagnostic::line)
                                .thenComparing(Diagnostic::code))
                .toList();
    }

    int suppressed() {
        return ignored.size();
    }

    /** The comments for the checker on the lines of a place. */
    private static List<String> commentsAt(Place place) {
        Map<Integer, String> comments = place.file().comments();
        List<String> here = new ArrayList<>();
        if (!comments.isEmpty()) {
            int last = place.file().line(place.last());
            for (int line = place.line(); line <= last; line++) {
                if (comments.containsKey(line)) {
                    here.add(comments.get(line));
                }
            }
        }
        return here;
    }

    static boolean isMarkedExternal(Place place) {
        return commentsAt(place).stream().anyMatch(each -> EXTERNAL.matcher(each).find());
    }

    private static List<String> ignoredIn(String comment) {
        Matcher match = IGNORE.matcher(comment);
        return match.find() ? List.of(COMMA.split(match.group(1))) : List.of();
    }

    /** Tells about each comment that was meant for the checker and says nothing to it. */
    void checkComments(List<SourceFile> files) {
        for (SourceFile file : files) {
            file.comments()
                    .forEach(
                            (line, comment) -> {
                                if (saysNothing(comment)) {
                                    tellOfComment(file, line, comment);
                                }
                            });
        }
    }

    private static boolean saysNothing(String comment) {
        List<String> named = ignoredIn(comment);
        boolean isKnown = !named.isEmpty() && CODES.containsAll(named);
        if (isKnown || EXTERNAL.matcher(comment).find()) {
            return false;
        }
        Matcher word = FIRST_WORD.matcher(comment);
        String first = word.find() ? word.group() : "";
        return Likeness.of(first, "ignore") >= IS_MEANT
                || Likeness.of(first, "external") >= IS_MEANT;
    }

    private void tellOfComment(SourceFile file, int line, String comment) {
        long begin = file.unit().getLineMap().getStartPosition(line);
        add(
                "FLOW000",
                Severity.WARNING,
                new Place(file, null, begin, begin),
                "",
                null,
                new Said(
                        "\"// flow: " + comment + "\" does nothing",
                        "a comment has to name the rules it is about, so that it hides no others",
                        "write // flow: ignore FLOW001, or // flow: external for a state that other"
                                + " code handles"));
    }
}
