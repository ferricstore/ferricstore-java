package com.ferricstore.check;

/** The code of a project, and what is known of the values in it. */
final class Project {
    /** Names of values that lead in a circle, or through too many places, are followed this far. */
    static final int MAX_DEPTH = 40;

    private final Program program;
    private final Index index;
    private final Values values = new Values(this);
    private final Functions functions = new Functions(this);
    private final Tables tables = new Tables(this);
    private final Texts texts = new Texts(this);
    private final Options options = new Options(this);

    Project(Program program) {
        this.program = program;
        index = new Index(program);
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
