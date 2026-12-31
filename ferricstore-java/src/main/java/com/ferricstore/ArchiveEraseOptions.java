package com.ferricstore;

import java.time.Duration;

/**
 * Options for {@link FerricStoreClient#archiveErase(ArchiveEraseOptions)} ({@code
 * FLOW.ARCHIVE.ERASE}, {@code ferricstore2} 0.2.18+).
 *
 * <p>Erasing rewrites affected packs in S3 and may take several seconds per pack, so {@code
 * timeout} defaults to 60 seconds ({@link #DEFAULT_TIMEOUT}). Never treat a timeout or error as a
 * completed erase: retry once the underlying cause is resolved.
 *
 * <pre>{@code
 * ArchiveEraseResult erased = client.archiveErase(ArchiveEraseOptions.builder("invoice-7")
 *         .partitionKey("acme")
 *         .build());
 * System.out.println("erased " + erased.flows() + " runs across " + erased.packs() + " packs");
 * }</pre>
 *
 * @param id Flow identifier to erase
 * @param partitionKey partition the Flow was created with; {@code null} for Flows created without a
 *     partition
 * @param fromMs earliest finish timestamp in milliseconds (inclusive), or {@code null} for every
 *     run
 * @param toMs latest finish timestamp in milliseconds (inclusive), or {@code null} for every run
 * @param timeout client-side request timeout; {@code null} defaults to {@link #DEFAULT_TIMEOUT} (60
 *     seconds)
 */
public record ArchiveEraseOptions(
        String id, String partitionKey, Long fromMs, Long toMs, Duration timeout) {
    /** Default request timeout for {@code FLOW.ARCHIVE.ERASE}: 60 seconds. */
    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(60);

    /**
     * Validates the id, optional partition, time range, and timeout.
     *
     * @throws IllegalArgumentException if any field is invalid, {@code fromMs > toMs}, or {@code
     *     timeout} is zero or negative
     */
    public ArchiveEraseOptions {
        FlowValidation.requireText(id, "id");
        FlowArchives.requireOptionalPartition(partitionKey);
        FlowArchives.requireTimeRange(fromMs, toMs);
        timeout = timeout == null ? DEFAULT_TIMEOUT : timeout;
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
    }

    /**
     * Creates erase options using {@link #DEFAULT_TIMEOUT} (60 seconds).
     *
     * <pre>{@code
     * ArchiveEraseOptions options = new ArchiveEraseOptions("invoice-7", "acme", null, null);
     * }</pre>
     *
     * @param id Flow identifier
     * @param partitionKey partition key, or {@code null}
     * @param fromMs earliest finish timestamp in milliseconds, or {@code null}
     * @param toMs latest finish timestamp in milliseconds, or {@code null}
     */
    public ArchiveEraseOptions(String id, String partitionKey, Long fromMs, Long toMs) {
        this(id, partitionKey, fromMs, toMs, DEFAULT_TIMEOUT);
    }

    /**
     * Creates erase options for an id created without a named partition, using {@link
     * #DEFAULT_TIMEOUT}.
     *
     * <pre>{@code
     * ArchiveEraseOptions options = new ArchiveEraseOptions("invoice-7");
     * }</pre>
     *
     * @param id Flow identifier
     */
    public ArchiveEraseOptions(String id) {
        this(id, null, null, null, DEFAULT_TIMEOUT);
    }

    /**
     * Starts a builder for {@link ArchiveEraseOptions}.
     *
     * <pre>{@code
     * ArchiveEraseOptions options = ArchiveEraseOptions.builder("invoice-7")
     *         .partitionKey("acme")
     *         .timeout(Duration.ofSeconds(90))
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
     * Collects settings for {@link ArchiveEraseOptions}.
     *
     * <pre>{@code
     * ArchiveEraseOptions.builder("invoice-7").partitionKey("acme").build();
     * }</pre>
     */
    public static final class Builder {
        private final String id;
        private String partitionKey;
        private Long fromMs;
        private Long toMs;
        private Duration timeout = DEFAULT_TIMEOUT;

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
         * Restricts erasure to runs that finished at or after {@code value}.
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
         * Restricts erasure to runs that finished at or before {@code value}.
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
         * Sets the client-side request timeout. Defaults to {@link
         * ArchiveEraseOptions#DEFAULT_TIMEOUT} (60 seconds).
         *
         * @param value positive timeout duration
         * @return this builder
         * @throws IllegalArgumentException if {@code value} is null, zero, or negative
         */
        public Builder timeout(Duration value) {
            if (value == null || value.isZero() || value.isNegative()) {
                throw new IllegalArgumentException("timeout must be positive");
            }
            this.timeout = value;
            return this;
        }

        /**
         * Builds the options.
         *
         * @return validated archive-erase options
         */
        public ArchiveEraseOptions build() {
            return new ArchiveEraseOptions(id, partitionKey, fromMs, toMs, timeout);
        }
    }
}
