package com.ferricstore;

/**
 * The conditions for {@link SortedSetStore#zadd(String, List, ZAddOptions)}.
 *
 * <p>Without options a new value is added and an existing one gets the new score.
 *
 * <p>A leaderboard where a worse result never replaces a better one:
 *
 * <pre>{@code
 * ZAddOptions bestOnly = ZAddOptions.builder().gt(true).ch(true).build();
 * Object changed =
 *         client.zset().zadd("highscores", List.of(new ZAddMember(410, "ada")), bestOnly);
 * }</pre>
 *
 * @param nx only add new values; never change a score
 * @param xx only change scores; never add a value
 * @param gt change a score only when the new one is higher; new values are still added
 * @param lt change a score only when the new one is lower; new values are still added
 * @param ch count changed scores in the result, not only new values
 * @param incr add the given number to the score instead of replacing it, for exactly one value
 */
public record ZAddOptions(
        boolean nx, boolean xx, boolean gt, boolean lt, boolean ch, boolean incr) {
    /**
     * Checks that the conditions fit together.
     *
     * @throws IllegalArgumentException if {@code nx} is combined with {@code xx}, {@code gt} or
     *     {@code lt}, or {@code gt} with {@code lt}
     */
    public ZAddOptions {
        if (nx && xx) {
            throw new IllegalArgumentException("ZADD NX and XX options are mutually exclusive");
        }
        if (gt && lt) {
            throw new IllegalArgumentException("ZADD GT and LT options are mutually exclusive");
        }
        if (nx && (gt || lt)) {
            throw new IllegalArgumentException("ZADD NX cannot be combined with GT or LT");
        }
    }

    /**
     * Starts a set of options where nothing is set.
     *
     * <pre>{@code
     * ZAddOptions newPlayersOnly = ZAddOptions.builder().nx(true).build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects the conditions for one {@code zadd}; call only what you need.
     *
     * <pre>{@code
     * ZAddOptions lowestPrice = ZAddOptions.builder().lt(true).build();
     * }</pre>
     */
    public static final class Builder {
        private boolean nx;
        private boolean xx;
        private boolean gt;
        private boolean lt;
        private boolean ch;
        private boolean incr;

        /** Starts with nothing set. */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Builder() {}

        /**
         * Only adds new values and never changes a score.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder nx(boolean value) {
            nx = value;
            return this;
        }

        /**
         * Only changes scores and never adds a value.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder xx(boolean value) {
            xx = value;
            return this;
        }

        /**
         * Changes a score only when the new one is higher.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder gt(boolean value) {
            gt = value;
            return this;
        }

        /**
         * Changes a score only when the new one is lower.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder lt(boolean value) {
            lt = value;
            return this;
        }

        /**
         * Counts changed scores in the result, not only new values.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder ch(boolean value) {
            ch = value;
            return this;
        }

        /**
         * Adds the number to the score instead of replacing it, and makes {@code zadd} return the
         * new score.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder incr(boolean value) {
            incr = value;
            return this;
        }

        /**
         * Finishes the options.
         *
         * @return the options to pass to {@link SortedSetStore#zadd(String, List, ZAddOptions)}
         * @throws IllegalArgumentException if two of them exclude each other
         */
        public ZAddOptions build() {
            return new ZAddOptions(nx, xx, gt, lt, ch, incr);
        }
    }
}
