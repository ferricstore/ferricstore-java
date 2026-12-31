package com.ferricstore;

/**
 * Options for {@link FerricStoreClient#archiveRestore(ArchiveRestoreOptions)} ({@code
 * FLOW.ARCHIVE.RESTORE}, {@code ferricstore2} 0.2.18+).
 *
 * <pre>{@code
 * ArchivedFlow restored = client.archiveRestore(ArchiveRestoreOptions.builder("invoice-7")
 *         .partitionKey("acme")
 *         .retentionTtlMs(86_400_000L)
 *         .build());
 * }</pre>
 *
 * @param id Flow identifier
 * @param partitionKey partition the Flow was created with; {@code null} for Flows created without a
 *     partition
 * @param fromMs earliest finish timestamp in milliseconds (inclusive), or {@code null} for any time
 * @param toMs latest finish timestamp in milliseconds (inclusive), or {@code null} for the latest
 *     run
 * @param retentionTtlMs how long the restored Flow stays on the node from now in milliseconds, or
 *     {@code null} to reuse its original retention TTL
 */
public record ArchiveRestoreOptions(
        String id, String partitionKey, Long fromMs, Long toMs, Long retentionTtlMs) {
    /**
     * Validates the id, optional partition, time range, and optional retention TTL.
     *
     * @throws IllegalArgumentException if any field is invalid or {@code fromMs > toMs}
     */
    public ArchiveRestoreOptions {
        FlowValidation.requireText(id, "id");
        FlowArchives.requireOptionalPartition(partitionKey);
        FlowArchives.requireTimeRange(fromMs, toMs);
        FlowValidation.requireOptionalPositive(retentionTtlMs, "retentionTtlMs");
    }

    /**
     * Creates restore options for an id created without a named partition.
     *
     * <pre>{@code
     * ArchiveRestoreOptions options = new ArchiveRestoreOptions("invoice-7");
     * }</pre>
     *
     * @param id Flow identifier
     */
    public ArchiveRestoreOptions(String id) {
        this(id, null, null, null, null);
    }

    /**
     * Starts a builder for {@link ArchiveRestoreOptions}.
     *
     * <pre>{@code
     * ArchiveRestoreOptions options = ArchiveRestoreOptions.builder("invoice-7")
     *         .partitionKey("acme")
     *         .retentionTtlMs(86_400_000L)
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
     * Collects settings for {@link ArchiveRestoreOptions}.
     *
     * <pre>{@code
     * ArchiveRestoreOptions.builder("invoice-7").partitionKey("acme").build();
     * }</pre>
     */
    public static final class Builder {
        private final String id;
        private String partitionKey;
        private Long fromMs;
        private Long toMs;
        private Long retentionTtlMs;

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
         * Restricts restore to runs that finished at or after {@code value}.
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
         * Restricts restore to runs that finished at or before {@code value}. Pass this to restore
         * an earlier run when a newer pack is damaged or deleted.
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
         * Sets how long the restored Flow stays on the node from now.
         *
         * @param value positive duration in milliseconds
         * @return this builder
         */
        public Builder retentionTtlMs(long value) {
            FlowValidation.requirePositive(value, "retentionTtlMs");
            this.retentionTtlMs = value;
            return this;
        }

        /**
         * Builds the options.
         *
         * @return validated archive-restore options
         */
        public ArchiveRestoreOptions build() {
            return new ArchiveRestoreOptions(id, partitionKey, fromMs, toMs, retentionTtlMs);
        }
    }
}
