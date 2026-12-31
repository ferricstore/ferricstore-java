package com.ferricstore;

/**
 * An archive pack whose index or object could not be read during {@code FLOW.ARCHIVE.GET}, {@code
 * FLOW.ARCHIVE.LIST}, or {@code FLOW.ARCHIVE.RESTORE}.
 *
 * <pre>{@code
 * ArchiveListPage page = client.archiveList(ArchiveListOptions.builder("invoice").build());
 * for (UnreadableArchivePack skipped : page.unreadable()) {
 *     System.err.println("unreadable pack " + skipped.pack() + ": " + skipped.why());
 * }
 * }</pre>
 *
 * @param pack pack UUIDv7 identifier
 * @param why human-readable reason the pack could not be read
 */
public record UnreadableArchivePack(String pack, String why) {}
