package com.ferricstore;

/**
 * The conditions for {@link GeoStore#geoadd(String, java.util.List, GeoAddOptions)}.
 *
 * <p>Without options a new place is added and a known one is moved.
 *
 * <p>Register shops once and never move them by accident:
 *
 * <pre>{@code
 * GeoAddOptions newOnly = GeoAddOptions.builder().nx(true).build();
 * client.geo().geoadd("shops", List.of(new GeoMember(13.40, 52.52, "berlin-1")), newOnly);
 * }</pre>
 *
 * @param nx only add new places; never move one
 * @param xx only move known places; never add one
 * @param ch count moved places in the result, not only new ones
 */
public record GeoAddOptions(boolean nx, boolean xx, boolean ch) {
    /**
     * Checks that the conditions fit together.
     *
     * @throws IllegalArgumentException if both {@code nx} and {@code xx} are set
     */
    public GeoAddOptions {
        if (nx && xx) {
            throw new IllegalArgumentException("GEOADD NX and XX options are mutually exclusive");
        }
    }

    /**
     * Starts a set of options where nothing is set.
     *
     * <pre>{@code
     * GeoAddOptions moveOnly = GeoAddOptions.builder().xx(true).build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects the conditions for one {@code geoadd}; call only what you need.
     *
     * <pre>{@code
     * GeoAddOptions countMoves = GeoAddOptions.builder().ch(true).build();
     * }</pre>
     */
    public static final class Builder {
        private boolean nx;
        private boolean xx;
        private boolean ch;

        /** Starts with nothing set. */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Builder() {}

        /**
         * Only adds new places and never moves one.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder nx(boolean value) {
            nx = value;
            return this;
        }

        /**
         * Only moves known places and never adds one.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder xx(boolean value) {
            xx = value;
            return this;
        }

        /**
         * Counts moved places in the result, not only new ones.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder ch(boolean value) {
            ch = value;
            return this;
        }

        /**
         * Finishes the options.
         *
         * @return the options to pass to {@link GeoStore#geoadd(String, java.util.List,
         *     GeoAddOptions)}
         * @throws IllegalArgumentException if both {@code nx} and {@code xx} are set
         */
        public GeoAddOptions build() {
            return new GeoAddOptions(nx, xx, ch);
        }
    }
}
