package com.ferricstore;

/**
 * Options for {@link FerricStoreClient#archiveGet(ArchiveGetOptions)} ({@code FLOW.ARCHIVE.GET},
 * {@code ferricstore2} 0.2.18+).
 *
 * <pre>{@code
 * ArchivedFlow invoice = client.archiveGet(ArchiveGetOptions.builder("invoice-7")
 *         .partitionKey("acme")
 *         .history(10)
 *         .build());
 * }</pre>
 *
 * @param id Flow identifier
 * @param partitionKey partition the Flow was created with; {@code null} for Flows created without a
 *     partition
 * @param fromMs earliest finish timestamp in milliseconds (inclusive), or {@code null} for any time
 * @param toMs latest finish timestamp in milliseconds (inclusive), or {@code null} for any time
 * @param history number of trailing history events to include (0 to 10,000), or {@code null} for 0
 * @param maxBytes omit payloads, results, errors, or values larger than this many bytes, or {@code
 *     null} for no limit
 */
public record ArchiveGetOptions(
        String id, String partitionKey, Long fromMs, Long toMs, Integer history, Long maxBytes) {
    /** Maximum number of history events returned in one {@code FLOW.ARCHIVE.GET} reply. */
    public static final int MAX_HISTORY_EVENTS = 10_000;

    /**
     * Validates the id, optional partition, time range, history count, and byte limit.
     *
     * @throws IllegalArgumentException if any field is invalid or {@code fromMs > toMs}
     */
    public ArchiveGetOptions {
        FlowValidation.requireText(id, "id");
        FlowArchives.requireOptionalPartition(partitionKey);
        FlowArchives.requireTimeRange(fromMs, toMs);
        FlowArchives.requireOptionalHistory(history);
        FlowValidation.requireOptionalNonNegative(maxBytes, "maxBytes");
    }

    /**
     * Creates get options for an id created without a named partition.
     *
     * <pre>{@code
     * ArchiveGetOptions options = new ArchiveGetOptions("invoice-7");
     * }</pre>
     *
     * @param id Flow identifier
     */
    public ArchiveGetOptions(String id) {
        this(id, null, null, null, null, null);
    }

    /**
     * Starts a builder for {@link ArchiveGetOptions}.
     *
     * <pre>{@code
     * ArchiveGetOptions options = ArchiveGetOptions.builder("invoice-7")
     *         .partitionKey("acme")
     *         .history(5)
     *         .build();
     * }</pre>
     *
     * @param id Flow identifier
     * @return a new builder
     */
    public static Builder builder(String id) {
        return new Builder(id);
    }

    /**
     * Collects settings for {@link ArchiveGetOptions}.
     *
     * <pre>{@code
     * ArchiveGetOptions.builder("invoice-7").partitionKey("acme").maxBytes(65_536).build();
     * }</pre>
     */
    public static final class Builder {
        private final String id;
        private String partitionKey;
        private Long fromMs;
        private Long toMs;
        private Integer history;
        private Long maxBytes;

        private Builder(String id) {
            this.id = id;
        }

        /**
         * Sets the partition the Flow was created with.
         *
         * @param value partition key, or {@code null} for Flows created without a partition
         * @return this builder
         */
        public Builder partitionKey(String value) {
            this.partitionKey = value;
            return this;
        }

        /**
         * Restricts the search to runs that finished at or after {@code value}.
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
         * Restricts the search to runs that finished at or before {@code value}.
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
         * Requests up to {@code value} trailing history events alongside the archived Flow.
         *
         * @param value 0 to {@value ArchiveGetOptions#MAX_HISTORY_EVENTS}
         * @return this builder
         */
        public Builder history(int value) {
            FlowArchives.requireOptionalHistory(value);
            this.history = value;
            return this;
        }

        /**
         * Omits payloads, results, errors, or values larger than {@code value} bytes.
         *
         * @param value non-negative byte limit
         * @return this builder
         */
        public Builder maxBytes(long value) {
            FlowValidation.requireNonNegative(value, "maxBytes");
            this.maxBytes = value;
            return this;
        }

        /**
         * Builds the options.
         *
         * @return validated archive-get options
         */
        public ArchiveGetOptions build() {
            return new ArchiveGetOptions(id, partitionKey, fromMs, toMs, history, maxBytes);
        }
    }
}
