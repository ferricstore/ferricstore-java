package com.ferricstore;

/**
 * The size of the counter table behind {@link TopKStore#reserve(String, long, TopKReserveOptions)}.
 *
 * <p>A larger table counts more exactly and takes more memory. Without options the server picks the
 * size.
 *
 * <pre>{@code
 * TopKReserveOptions exact = TopKReserveOptions.builder().width(2_000).depth(7).build();
 * client.topk().reserve("searches:today", 10, exact);
 * }</pre>
 *
 * @param width counters per row; {@code null} for the server's default
 * @param depth number of rows; {@code null} for the server's default
 */
public record TopKReserveOptions(Long width, Long depth) {
    /**
     * Checks the size.
     *
     * @throws IllegalArgumentException if only one of the two is given, or one is not positive
     */
    public TopKReserveOptions {
        if (width == null && depth != null || width != null && depth == null) {
            throw new IllegalArgumentException(
                    "TOPK.RESERVE width and depth must be provided together");
        }
        if (width != null && width <= 0 || depth != null && depth <= 0) {
            throw new IllegalArgumentException("TOPK.RESERVE width and depth must be positive");
        }
    }

    /**
     * Starts a set of options where the server picks the size.
     *
     * <pre>{@code
     * TopKReserveOptions options = TopKReserveOptions.builder().width(1_000).depth(5).build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects the size of the counter table; give both numbers or neither.
     *
     * <pre>{@code
     * TopKReserveOptions options = TopKReserveOptions.builder().width(1_000).depth(5).build();
     * }</pre>
     */
    public static final class Builder {
        private Long width;
        private Long depth;

        /** Starts with a size chosen by the server. */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Builder() {}

        /**
         * Sets how many counters each row has.
         *
         * @param value a positive number; needs {@code depth} too
         * @return this builder
         */
        public Builder width(long value) {
            width = value;
            return this;
        }

        /**
         * Sets how many rows the table has.
         *
         * @param value a positive number; needs {@code width} too
         * @return this builder
         */
        public Builder depth(long value) {
            depth = value;
            return this;
        }

        /**
         * Finishes the options.
         *
         * @return the options to pass to {@link TopKStore#reserve(String, long,
         *     TopKReserveOptions)}
         * @throws IllegalArgumentException if only one number is given, or one is not positive
         */
        public TopKReserveOptions build() {
            return new TopKReserveOptions(width, depth);
        }
    }
}
