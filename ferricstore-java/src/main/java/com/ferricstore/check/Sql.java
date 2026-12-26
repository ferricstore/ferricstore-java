package com.ferricstore.check;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads the few forms of SQL that matter here, and says nothing about the rest. This is no parser.
 */
final class Sql {
    private static final Pattern TOKEN =
            Pattern.compile(
                    "(?<space>\\s+|--[^\\n]*|/\\*.*?\\*/)"
                            + "|(?<text>'(?:[^']|'')*')"
                            + "|(?<quoted>\"(?:[^\"]|\"\")*\"|`[^`]*`|\\[[a-z_]\\w*\\])"
                            + "|(?<given>[:$@]\\w+|\\?\\d*|#\\{[^}]*\\})"
                            + "|(?<name>[\\p{L}_][\\p{L}\\p{N}_]*)"
                            + "|(?<number>\\d+(?:\\.\\d+)?)"
                            + "|(?<sign>::|\\|\\||<>|!=|<=|>=)"
                            + "|(?<other>.)",
                    Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    private static final List<String> KINDS =
            List.of("space", "text", "quoted", "given", "name", "number", "sign", "other");

    private static final Set<String> VERBS =
            Set.of("delete", "insert", "merge", "replace", "select", "update");
    private static final Set<String> AFTER_SET =
            Set.of("from", "limit", "order", "output", "returning", "where");
    private static final Set<String> BY_AMOUNT = Set.of("*", "+", "-", "/", "||");
    private static final Set<String> OR_ZERO = Set.of("coalesce", "ifnull", "isnull", "nvl");
    private static final int ANY_DEPTH = -1;

    private final String text;

    private Sql(String text) {
        this.text = text;
    }

    /** The statements of a text. A text that is no SQL gives none. */
    static List<Statement> statementsIn(String text) {
        Sql sql = new Sql(text);
        return split(sql.parts(), ";").stream()
                .map(sql::statement)
                .filter(Objects::nonNull)
                .toList();
    }

    /** One word or sign. */
    private record Part(String kind, String text, int begin, int end, int depth) {
        boolean isName() {
            return "name".equals(kind) || "quoted".equals(kind);
        }

        boolean isWord(Set<String> words) {
            return "name".equals(kind) && words.contains(text);
        }

        boolean is(String sign) {
            return text.equals(sign) && !"text".equals(kind);
        }
    }

    private List<Part> parts() {
        List<Part> found = new ArrayList<>();
        int depth = 0;
        Matcher match = TOKEN.matcher(text);
        while (match.find()) {
            String kind = kindOf(match);
            String written = match.group();
            if (")".equals(written)) {
                depth = Math.max(depth - 1, 0);
            }
            if (!"space".equals(kind)) {
                String clean =
                        "quoted".equals(kind)
                                ? written.substring(1, written.length() - 1)
                                : written;
                found.add(part(kind, clean, match, depth));
            }
            if ("(".equals(written)) {
                depth++;
            }
        }
        return found;
    }

    private static Part part(String kind, String text, Matcher match, int depth) {
        return new Part(kind, text.toLowerCase(Locale.ROOT), match.start(), match.end(), depth);
    }

    private static String kindOf(Matcher match) {
        return KINDS.stream().filter(each -> match.group(each) != null).findFirst().orElse("");
    }

    /** The parts between these signs, without those in brackets. */
    private static List<List<Part>> split(List<Part> parts, String sign) {
        List<List<Part>> all = new ArrayList<>();
        int begin = 0;
        for (int place = 0; place < parts.size(); place++) {
            if (parts.get(place).is(sign) && parts.get(place).depth() == 0) {
                all.add(parts.subList(begin, place));
                begin = place + 1;
            }
        }
        all.add(parts.subList(begin, parts.size()));
        return all;
    }

    private Statement statement(List<Part> parts) {
        int first = find(parts, VERBS);
        if (first < 0 || first > 0 && !parts.get(0).isWord(Set.of("with"))) {
            return null;
        }
        String verb = parts.get(first).text();
        List<Part> rest = parts.subList(first + 1, parts.size());
        Statement found =
                switch (verb) {
                    case "insert", "replace" -> insert(verb, rest);
                    case "update" -> update(rest);
                    case "select" -> select(rest);
                    default -> null;
                };
        if (found != null && has(parts.subList(0, first), ANY_DEPTH, "do", "nothing")) {
            // "WITH new AS (INSERT ... DO NOTHING RETURNING key) UPDATE ..." checks by itself.
            return new Statement(verb, found.table(), null, true, false);
        }
        return found;
    }

    private Statement insert(String verb, List<Part> rest) {
        int into = find(rest, Set.of("into"));
        // Between them: OR IGNORE, IGNORE, LOW_PRIORITY.
        if (into < 0 || into > 2 || !rest.subList(0, into).stream().allMatch(Part::isName)) {
            return null;
        }
        Name table = name(rest, into + 1);
        if (table.text().isEmpty()) {
            return null;
        }
        List<Part> how = rest.subList(0, into);
        List<Part> tail = rest.subList(table.end(), rest.size());
        boolean ignores =
                find(how, Set.of("ignore")) >= 0
                        || has(tail, ANY_DEPTH, "do", "nothing")
                        || has(tail, ANY_DEPTH, "where", "not", "exists");
        boolean replaces = "replace".equals(verb) || find(how, Set.of("replace")) >= 0;
        boolean isMerged = has(tail, 0, "on", "conflict") || has(tail, 0, "on", "duplicate", "key");
        String change = null;
        int update = find(tail, Set.of("update"));
        if (isMerged && update >= 0) {
            int begin = update + 1;
            boolean hasSet = begin < tail.size() && tail.get(begin).isWord(Set.of("set"));
            change = change(tail.subList(hasSet ? begin + 1 : begin, tail.size()));
        }
        return new Statement(
                "insert", table.text(), change, ignores || replaces || isMerged, ignores);
    }

    private Statement update(List<Part> rest) {
        int begin = 0;
        while (begin < rest.size()
                && rest.get(begin).isWord(Set.of("ignore", "low_priority", "only"))) {
            begin++;
        }
        String table = name(rest, begin).text();
        int changes = find(rest, Set.of("set"));
        return table.isEmpty() || changes < 0
                ? null
                : new Statement(
                        "update",
                        table,
                        change(rest.subList(changes + 1, rest.size())),
                        false,
                        false);
    }

    private static Statement select(List<Part> rest) {
        int source = first(rest, each -> each.isWord(Set.of("from")));
        String table = source < 0 ? "" : name(rest, source + 1).text();
        return table.isEmpty() ? null : new Statement("select", table, null, false, false);
    }

    /** The first change by an amount after SET, as it is written, or {@code null}. */
    private String change(List<Part> parts) {
        int end = find(parts, AFTER_SET);
        List<Part> changes = end < 0 ? parts : parts.subList(0, end);
        List<Part> condition = end < 0 ? List.of() : parts.subList(end, parts.size());
        String found = null;
        Set<String> fixed = new HashSet<>();
        for (List<Part> each : split(changes, ",")) {
            int equals = first(each, one -> one.is("="));
            if (equals < 1 || !each.get(equals - 1).isName()) {
                continue;
            }
            String column = each.get(equals - 1).text();
            if (!usesItself(column, each.subList(equals + 1, each.size()))) {
                fixed.add(column);
            } else if (found == null) {
                found =
                        text.substring(each.get(0).begin(), each.get(each.size() - 1).end())
                                .strip()
                                .replaceAll("\\s+", " ");
            }
        }
        // "SET state = 'paid', ... WHERE state = 'open'" finds nothing the second time.
        boolean isGuarded =
                condition.stream().anyMatch(each -> each.isName() && fixed.contains(each.text()));
        return isGuarded ? null : found;
    }

    /** Whether a value is the column with something added to it, or taken from it. */
    private static boolean usesItself(String column, List<Part> value) {
        for (int place = 0; place < value.size(); place++) {
            if (value.get(place).isName() && value.get(place).text().equals(column)) {
                int first = place;
                while (first >= 2 && value.get(first - 1).is(".")) {
                    first -= 2;
                }
                if (isChanged(value, first, place)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Whether something is added to these parts, also with brackets or COALESCE around them. */
    private static boolean isChanged(List<Part> value, int begin, int end) {
        int first = begin;
        int last = end;
        while (first > 0 && value.get(first - 1).is("(")) {
            int closing = closing(value, first - 1);
            boolean isCall = first > 1 && value.get(first - 2).isName();
            if (isCall ? !value.get(first - 2).isWord(OR_ZERO) : closing != last + 1) {
                break;
            }
            first -= isCall ? 2 : 1;
            last = closing;
        }
        return first > 0 && isAmount(value.get(first - 1))
                || last + 1 < value.size() && isAmount(value.get(last + 1));
    }

    private static boolean isAmount(Part sign) {
        return BY_AMOUNT.contains(sign.text());
    }

    private static int closing(List<Part> parts, int opening) {
        for (int place = opening + 1; place < parts.size(); place++) {
            if (parts.get(place).is(")")
                    && parts.get(place).depth() == parts.get(opening).depth()) {
                return place;
            }
        }
        return parts.size();
    }

    /** The last part of {@code shop.payments}, and where the text goes on. */
    private record Name(String text, int end) {}

    private static Name name(List<Part> parts, int begin) {
        String found = "";
        int place = begin;
        while (place < parts.size() && parts.get(place).isName()) {
            found = parts.get(place).text();
            place++;
            if (place >= parts.size() || !parts.get(place).is(".")) {
                break;
            }
            place++;
        }
        return new Name(found, place);
    }

    private static int first(List<Part> parts, Predicate<Part> isOne) {
        for (int place = 0; place < parts.size(); place++) {
            if (isOne.test(parts.get(place))) {
                return place;
            }
        }
        return -1;
    }

    /** Where the first of these words is, outside of brackets, or -1. */
    private static int find(List<Part> parts, Set<String> words) {
        return first(parts, each -> each.depth() == 0 && each.isWord(words));
    }

    /** Whether these words come one after the other. */
    private static boolean has(List<Part> parts, int depth, String... words) {
        for (int begin = 0; begin + words.length <= parts.size(); begin++) {
            boolean isAll = depth == ANY_DEPTH || parts.get(begin).depth() == depth;
            for (int place = 0; place < words.length && isAll; place++) {
                isAll = parts.get(begin + place).isWord(Set.of(words[place]));
            }
            if (isAll) {
                return true;
            }
        }
        return false;
    }
}
