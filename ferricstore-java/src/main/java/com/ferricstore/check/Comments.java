package com.ferricstore.check;

import java.util.HashMap;
import java.util.Map;

/** Finds the comments for the checker, such as {@code // flow: external}, by their line. */
final class Comments {
    private static final String MARK = "flow:";

    private final String text;
    private final Map<Integer, String> found = new HashMap<>();
    private int place;
    private int line = 1;

    private Comments(String text) {
        this.text = text;
    }

    static Map<Integer, String> in(String text) {
        Comments comments = new Comments(text);
        if (text.contains(MARK)) {
            comments.read();
        }
        return comments.found;
    }

    private void read() {
        while (place < text.length()) {
            if (text.startsWith("//", place)) {
                note();
            } else if (text.startsWith("/*", place)) {
                skip("*/", 2, false);
            } else if (text.startsWith("\"\"\"", place)) {
                skip("\"\"\"", 3, true);
            } else if (text.charAt(place) == '"' || text.charAt(place) == '\'') {
                skip(text.substring(place, place + 1), 1, true);
            } else {
                step();
            }
        }
    }

    private void note() {
        int end = text.indexOf('\n', place);
        end = end < 0 ? text.length() : end;
        String comment = text.substring(place + 2, end).strip();
        if (comment.startsWith(MARK)) {
            found.put(line, comment.substring(MARK.length()).strip());
        }
        place = end;
    }

    /** Goes to the end of a text or of a comment. A backslash hides the character after it. */
    private void skip(String end, int begin, boolean hides) {
        place += begin;
        while (place < text.length() && !text.startsWith(end, place)) {
            if (hides && text.charAt(place) == '\\') {
                step();
            }
            step();
        }
        place += end.length();
    }

    private void step() {
        if (place < text.length() && text.charAt(place) == '\n') {
            line++;
        }
        place++;
    }
}
