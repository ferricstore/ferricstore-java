package com.ferricstore;

import java.util.List;

/**
 * One page returned by {@link FerricStoreClient#archiveList(ArchiveListOptions)} ({@code
 * FLOW.ARCHIVE.LIST}).
 *
 * <p>Continue paging while {@link #cursor()} is non-null, even when {@link #flows()} is empty: each
 * call inspects up to 64 packs or 5 seconds. {@link
 * FerricStoreClient#iterateArchiveList(ArchiveListOptions)} handles paging and deduplication across
 * overlapping packs automatically.
 *
 * <pre>{@code
 * ArchiveListPage page = client.archiveList(ArchiveListOptions.builder("invoice").limit(20).build());
 * System.out.println("got " + page.flows().size() + ", next cursor=" + page.cursor());
 * }</pre>
 *
 * @param flows archived Flow summaries on this page, newest pack first
 * @param cursor opaque cursor for the next page, or {@code null} when no more packs remain
 * @param unreadable pack indexes that could not be read while building this page
 */
public record ArchiveListPage(
        List<ArchivedFlowSummary> flows, String cursor, List<UnreadableArchivePack> unreadable) {
    /** Defensively copies {@code flows} and {@code unreadable}. */
    public ArchiveListPage {
        flows = ImmutableCopies.list(flows);
        unreadable = ImmutableCopies.list(unreadable);
    }
}
