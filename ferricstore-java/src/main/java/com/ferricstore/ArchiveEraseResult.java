package com.ferricstore;

/**
 * Answer to {@link FerricStoreClient#archiveErase(ArchiveEraseOptions)} ({@code
 * FLOW.ARCHIVE.ERASE}).
 *
 * <pre>{@code
 * ArchiveEraseResult erased = client.archiveErase(ArchiveEraseOptions.builder("invoice-7")
 *         .partitionKey("acme")
 *         .build());
 * if (ArchiveEraseResult.NODE_RUNNING.equals(erased.node())) {
 *     System.out.println("Flow is still running on the node; erase again after it finishes");
 * }
 * }</pre>
 *
 * @param flows number of archived Flow runs removed across all rewritten packs
 * @param packs number of packs rewritten or retired
 * @param node live state of the id on the node: {@code null} when absent, {@link #NODE_FINISHED}
 *     ({@code "finished"}) when finished and marked not to be re-archived, or {@link #NODE_RUNNING}
 *     ({@code "running"}) when still running
 */
public record ArchiveEraseResult(long flows, long packs, String node) {
    /**
     * Node still holds a finished copy whose retention has not ended; it will not be re-archived.
     */
    public static final String NODE_FINISHED = "finished";

    /** Node still holds a running Flow of this id; erase again after it finishes. */
    public static final String NODE_RUNNING = "running";
}
