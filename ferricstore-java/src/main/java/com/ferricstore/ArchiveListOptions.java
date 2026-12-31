package com.ferricstore;

/**
 * Options for {@link FerricStoreClient#archiveList(ArchiveListOptions)} and {@link
 * FerricStoreClient#iterateArchiveList(ArchiveListOptions)} ({@code FLOW.ARCHIVE.LIST}, {@code
 * ferricstore2} 0.2.18+).
 *
 * <pre>{@code
 * ArchiveListOptions query = ArchiveListOptions.builder("invoice")
 *         .partitionKey("acme")
 *         .state("completed")
 *         .limit(100)
 *         .build();
 * for (ArchivedFlowSummary flow : client.iterateArchiveList(query)) {
 *     System.out.println(flow.id() + " v" + flow.version());
 * }
 * }</pre>
 *
 * @param type Flow type to list
 * @param partitionKey restrict to this partition, or {@code null} for all partitions
 * @param state restrict to Flows that finished in this state, or {@code null} for all terminal
 *     states
 * @param fromMs earliest finish timestamp in milliseconds (inclusive), or {@code null} for any time
 * @param toMs latest finish timestamp in milliseconds (inclusive), or {@code null} for any time
 * @param limit maximum number of entries per page, from 1 to 1,000; {@code null} uses the server
 *     default of 100
 * @param cursor pagination cursor returned by a previous {@link ArchiveListPage}, or {@code null}
 *     to start from the newest pack
 */
public record ArchiveListOptions(
        String type,
        String partitionKey,
        String state,
        Long fromMs,
        Long toMs,
        Integer limit,
        String cursor) {
    /** Default page size when {@code limit} is omitted. */
    public static final int DEFAULT_LIMIT = 100;

    /** Maximum page size accepted by {@code FLOW.ARCHIVE.LIST}. */
    public static final int MAX_LIMIT = 1_000;

    /**
     * Validates {@code type}, optional filters, time range, limit, and cursor.
     *
     * @throws IllegalArgumentException if any field is invalid or {@code fromMs > toMs}
     */
    public ArchiveListOptions {
        FlowValidation.requireText(type, "type");
        FlowArchives.requireOptionalPartition(partitionKey);
        FlowArchives.requireOptionalNonEmpty(state, "state");
        FlowArchives.requireTimeRange(fromMs, toMs);
        FlowArchives.requireOptionalListLimit(limit);
        FlowArchives.requireOptionalNonEmpty(cursor, "cursor");
    }

    /**
     * Returns a copy of these options continuing from {@code nextCursor}.
     *
     * @param nextCursor cursor from {@link ArchiveListPage#cursor()}, or {@code null} to restart
     * @return options with the updated cursor
     */
    public ArchiveListOptions withCursor(String nextCursor) {
        return new ArchiveListOptions(type, partitionKey, state, fromMs, toMs, limit, nextCursor);
    }

    /**
     * Starts a builder for {@link ArchiveListOptions}.
     *
     * <pre>{@code
     * ArchiveListOptions options = ArchiveListOptions.builder("invoice").limit(50).build();
     * }</pre>
     *
     * @param type Flow type to list
     * @return a new builder
     */
    public static Builder builder(String type) {
        return new Builder(type);
    }

    /**
     * Collects settings for {@link ArchiveListOptions}.
     *
     * <pre>{@code
     * ArchiveListOptions.builder("invoice").partitionKey("acme").limit(50).build();
     * }</pre>
     */
    public static final class Builder {
        private final String type;
        private String partitionKey;
        private String state;
        private Long fromMs;
        private Long toMs;
        private Integer limit;
        private String cursor;

        private Builder(String type) {
            this.type = type;
        }

        /**
         * Restricts listing to one partition.
         *
         * @param value partition key, or {@code null} for all partitions
         * @return this builder
         */
        public Builder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        /**
         * Restricts listing to Flows that finished in the given state.
         *
         * @param value terminal state name, or {@code null} for all states
         * @return this builder
         */
        public Builder state(String value) {
            this.state = value;
            return this;
        }

        /**
         * Restricts listing to Flows that finished at or after {@code value}.
         *
         * @param value epoch milliseconds (non-negative)
         * @return this builder
         */
        public Builder fromMs(long value) {
            FlowValidation.requireNonNegative(value, "fromMs");
            this.fromMs = value;
            return this;
        }

        /**
         * Restricts listing to Flows that finished at or before {@code value}.
         *
         * @param value epoch milliseconds (non-negative)
         * @return this builder
         */
        public Builder toMs(long value) {
            FlowValidation.requireNonNegative(value, "toMs");
            this.toMs = value;
            return this;
        }

        /**
         * Sets the maximum number of Flows returned per page.
         *
         * @param value between 1 and {@value ArchiveListOptions#MAX_LIMIT}
         * @return this builder
         */
        public Builder limit(int value) {
            FlowArchives.requireOptionalListLimit(value);
            this.limit = value;
            return this;
        }

        /**
         * Resumes listing from a cursor returned by a previous {@link ArchiveListPage}.
         *
         * @param value cursor string, or {@code null} for the start
         * @return this builder
         */
        public Builder cursor(String value) {
            this.cursor = value;
            return this;
        }

        /**
         * Builds the options.
         *
         * @return validated archive-list options
         */
        public ArchiveListOptions build() {
            return new ArchiveListOptions(type, partitionKey, state, fromMs, toMs, limit, cursor);
        }
    }
}
