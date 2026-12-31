package com.ferricstore;

import java.util.List;

/**
 * Answer to {@link FerricStoreClient#archiveStatus()} ({@code FLOW.ARCHIVE.STATUS}).
 *
 * <pre>{@code
 * ArchiveStatus status = client.archiveStatus();
 * if (status.configured() && status.lastError() != null) {
 *     System.err.println("archive error: " + status.lastError());
 * }
 * }</pre>
 *
 * @param configured whether this node has an S3 archive configured
 * @param classes status for each configured class, or any class with packs or waiting Flows
 * @param lastError error message from the last failed archive attempt, or {@code null} once an
 *     attempt succeeds
 * @param lastErrorAtMs timestamp in milliseconds of {@code lastError}, or {@code null}
 * @param objects S3 object keys of stored packs when {@link ArchiveStatusOptions#objects()} was
 *     {@code true}; {@code null} when not requested
 */
public record ArchiveStatus(
        boolean configured,
        List<ArchiveClassStatus> classes,
        String lastError,
        Long lastErrorAtMs,
        List<String> objects) {
    /** Defensively copies {@code classes} and {@code objects}. */
    public ArchiveStatus {
        classes = ImmutableCopies.list(classes);
        objects = objects == null ? null : ImmutableCopies.list(objects);
    }
}
