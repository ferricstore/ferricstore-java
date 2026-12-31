package com.ferricstore;

/**
 * Options for {@link FerricStoreClient#archiveStatus(ArchiveStatusOptions)} ({@code
 * FLOW.ARCHIVE.STATUS}, {@code ferricstore2} 0.2.18+).
 *
 * <pre>{@code
 * ArchiveStatus status = client.archiveStatus(ArchiveStatusOptions.withObjects());
 * System.out.println("configured=" + status.configured() + ", objects=" + status.objects());
 * }</pre>
 *
 * @param objects when {@code true}, include the S3 object keys of every stored pack in {@link
 *     ArchiveStatus#objects()}
 */
public record ArchiveStatusOptions(boolean objects) {
    private static final ArchiveStatusOptions DEFAULTS = new ArchiveStatusOptions(false);
    private static final ArchiveStatusOptions WITH_OBJECTS = new ArchiveStatusOptions(true);

    /**
     * Default status options with {@code objects = false}.
     *
     * @return default options
     */
    public static ArchiveStatusOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Status options with {@code objects = true} to list stored pack object keys.
     *
     * @return options requesting object names
     */
    public static ArchiveStatusOptions withObjects() {
        return WITH_OBJECTS;
    }

    /**
     * Starts a builder for {@link ArchiveStatusOptions}.
     *
     * <pre>{@code
     * ArchiveStatusOptions options = ArchiveStatusOptions.builder().objects(true).build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects settings for {@link ArchiveStatusOptions}.
     *
     * <pre>{@code
     * ArchiveStatusOptions.builder().objects(true).build();
     * }</pre>
     */
    public static final class Builder {
        private boolean objects;

        private Builder() {}

        /**
         * Sets whether to include S3 object keys for every stored pack.
         *
         * @param value {@code true} to include object keys
         * @return this builder
         */
        public Builder objects(boolean value) {
            this.objects = value;
            return this;
        }

        /**
         * Builds the options.
         *
         * @return status options
         */
        public ArchiveStatusOptions build() {
            return objects ? WITH_OBJECTS : DEFAULTS;
        }
    }
}
