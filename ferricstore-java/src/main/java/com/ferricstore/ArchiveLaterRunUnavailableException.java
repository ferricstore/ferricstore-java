package com.ferricstore;

/**
 * {@link FerricStoreClient#archiveRestore(ArchiveRestoreOptions)} refused to restore without a
 * {@code toMs} bound because a newer run of the same Flow id may reside in a damaged or unreadable
 * pack, or its pack object was deleted from the bucket.
 *
 * <p>Pass {@link ArchiveRestoreOptions.Builder#toMs(long)} to choose a specific earlier run
 * explicitly.
 *
 * <pre>{@code
 * try {
 *     client.archiveRestore(ArchiveRestoreOptions.builder("invoice-7")
 *             .partitionKey("acme")
 *             .build());
 * } catch (ArchiveLaterRunUnavailableException ambiguous) {
 *     System.out.println("deleted=" + ambiguous.deleted() + ": " + ambiguous.getMessage());
 * }
 * }</pre>
 */
public final class ArchiveLaterRunUnavailableException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Whether the later run's pack object was deleted from the bucket rather than unreadable.
     *
     * @serial
     */
    private final boolean deleted;

    /**
     * Makes the exception from a server refusal on {@code FLOW.ARCHIVE.RESTORE}.
     *
     * @param message what the server said
     * @param deleted {@code true} if the later run's object was deleted from the bucket; {@code
     *     false} if a newer pack could not be read
     * @param cause the server's refusal
     */
    public ArchiveLaterRunUnavailableException(String message, boolean deleted, Throwable cause) {
        super(message, cause);
        this.deleted = deleted;
    }

    /**
     * Whether the later run's pack object was deleted from the bucket rather than damaged or
     * unreadable.
     *
     * @return {@code true} when deleted, {@code false} when unreadable/damaged
     */
    public boolean deleted() {
        return deleted;
    }
}
