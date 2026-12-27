package com.ferricstore.check;

import java.util.function.Supplier;

/** The code of a project, and what is known of the values in it. */
final class Project {
    /** Names of values that lead in a circle, or through too many places, are followed this far. */
    static final int MAX_DEPTH = 40;

    /** One question about a value looks at this many places, and is then given up. */
    private static final int MAX_STEPS = 2_000;

    private final Program program;
    private final Index index;
    private final Values values = new Values(this);
    private final Functions functions = new Functions(this);
    private final Tables tables = new Tables(this);
    private final Texts texts = new Texts(this);
    private final Options options = new Options(this);
    private int asked;
    private int steps;

    Project(Program program) {
        this.program = program;
        index = new Index(program);
    }

    /**
     * Answers a question about a value, or a part of one. Methods that all call each other have
     * more ways through them than anybody can follow, so that the steps of a question are counted.
     */
    <T> T ask(Supplier<T> question) {
        if (asked == 0) {
            steps = 0;
        }
        asked++;
        try {
            return question.get();
        } finally {
            asked--;
        }
    }

    /** Counts one more step, and tells whether the question has to be given up. */
    boolean isTooFar(int depth) {
        steps++;
        return depth > MAX_DEPTH || steps > MAX_STEPS;
    }

    Program program() {
        return program;
    }

    Index index() {
        return index;
    }

    Values values() {
        return values;
    }

    Functions functions() {
        return functions;
    }

    Tables tables() {
        return tables;
    }

    Texts texts() {
        return texts;
    }

    Options options() {
        return options;
    }
}
