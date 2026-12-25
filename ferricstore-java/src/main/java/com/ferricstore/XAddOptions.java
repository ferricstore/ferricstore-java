package com.ferricstore;

/**
 * How {@link StreamStore#xadd(String, Map, XAddOptions)} adds an entry: its ID, and how many old
 * entries to keep.
 *
 * <p>Without options the server chooses the ID and nothing is removed, so the stream grows until
 * you trim it.
 *
 * <p>Keep the events of the last seven days:
 *
 * <pre>{@code
 * long weekAgo = System.currentTimeMillis() - Duration.ofDays(7).toMillis();
 * XAddOptions options = XAddOptions.builder().minid(String.valueOf(weekAgo)).build();
 * client.stream().xadd("events:orders", Map.of("status", "paid"), options);
 * }</pre>
 *
 * @param id the ID of the entry; {@code "*"} lets the server choose
 * @param maxlen keep at most this many entries; {@code null} for no limit
 * @param minid remove entries with a lower ID, which means older ones; {@code null} for no limit
 * @param noMkStream add nothing when the stream does not exist
 * @param approximate allow the server to keep a few more entries than asked. FerricStore 0.12
 *     accepts it but trims exactly
 */
public record XAddOptions(
        String id, Long maxlen, String minid, boolean noMkStream, boolean approximate) {
    /**
     * Checks that the options fit together.
     *
     * @throws IllegalArgumentException if {@code id} or {@code minid} is blank, {@code maxlen} is
     *     negative, both limits are given, or {@code approximate} is set without a limit
     */
    public XAddOptions {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("XADD id must not be blank");
        }
        if (maxlen != null && maxlen < 0) {
            throw new IllegalArgumentException("XADD MAXLEN must be non-negative");
        }
        if (maxlen != null && minid != null) {
            throw new IllegalArgumentException("XADD accepts only one of MAXLEN or MINID");
        }
        if (minid != null && minid.isBlank()) {
            throw new IllegalArgumentException("XADD MINID must not be blank");
        }
        if (approximate && maxlen == null && minid == null) {
            throw new IllegalArgumentException(
                    "XADD approximate trimming requires MAXLEN or MINID");
        }
    }

    /**
     * Starts a set of options where the server chooses the ID and keeps everything.
     *
     * <pre>{@code
     * XAddOptions lastThousand = XAddOptions.builder().maxlen(1_000).build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects the options for one {@code xadd}; call only what you need.
     *
     * <pre>{@code
     * XAddOptions existingOnly = XAddOptions.builder().noMkStream(true).build();
     * }</pre>
     */
    public static final class Builder {
        private String id = "*";
        private Long maxlen;
        private String minid;
        private boolean noMkStream;
        private boolean approximate;

        /** Starts with an ID chosen by the server and no limit. */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Builder() {}

        /**
         * Sets the ID yourself, for example to copy a stream.
         *
         * @param value an ID higher than the last one, or {@code "*"} (the default) to let the
         *     server choose
         * @return this builder
         */
        public Builder id(String value) {
            id = value;
            return this;
        }

        /**
         * Removes the oldest entries when there are more than this many.
         *
         * @param value the number of entries to keep; not together with {@code minid}
         * @return this builder
         */
        public Builder maxlen(long value) {
            maxlen = value;
            return this;
        }

        /**
         * Removes entries that are older than an ID.
         *
         * @param value an ID, or a time in milliseconds as text; not together with {@code maxlen}
         * @return this builder
         */
        public Builder minid(String value) {
            minid = value;
            return this;
        }

        /**
         * Adds nothing when the stream does not exist, instead of creating it.
         *
         * @param value {@code true} to turn it on; off by default
         * @return this builder
         */
        public Builder noMkStream(boolean value) {
            noMkStream = value;
            return this;
        }

        /**
         * Allows the server to keep a few more entries than asked, which can be faster.
         *
         * @param value {@code true} to turn it on; needs {@code maxlen} or {@code minid}
         * @return this builder
         */
        public Builder approximate(boolean value) {
            approximate = value;
            return this;
        }

        /**
         * Finishes the options.
         *
         * @return the options to pass to {@link StreamStore#xadd(String, Map, XAddOptions)}
         * @throws IllegalArgumentException if they do not fit together; see {@link XAddOptions}
         */
        public XAddOptions build() {
            return new XAddOptions(id, maxlen, minid, noMkStream, approximate);
        }
    }
}
