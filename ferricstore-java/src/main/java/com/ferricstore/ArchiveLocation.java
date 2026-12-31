package com.ferricstore;

import java.util.List;

/**
 * Location of an archived Flow in S3, returned as part of {@link ArchivedFlow}.
 *
 * <pre>{@code
 * ArchivedFlow archived = client.archiveGet(ArchiveGetOptions.builder("invoice-7")
 *         .partitionKey("acme")
 *         .build());
 * if (archived != null) {
 *     ArchiveLocation loc = archived.archive();
 *     System.out.println("class=" + loc.className() + " pack=" + loc.pack());
 * }
 * }</pre>
 *
 * @param className archive class the pack belongs to
 * @param pack pack UUIDv7 identifier
 * @param unreadable newer packs that could not be read and might contain a later run of the same
 *     Flow id; empty when all packs were readable
 */
public record ArchiveLocation(
        String className, String pack, List<UnreadableArchivePack> unreadable) {
    /** Defensively copies {@code unreadable}. */
    public ArchiveLocation {
        unreadable = ImmutableCopies.list(unreadable);
    }
}
