package com.ferricstore;

/**
 * Summary of one archived Flow read from a pack index by {@link
 * FerricStoreClient#archiveList(ArchiveListOptions)} or {@link
 * FerricStoreClient#iterateArchiveList(ArchiveListOptions)}.
 *
 * <pre>{@code
 * for (ArchivedFlowSummary flow : client.iterateArchiveList(
 *         ArchiveListOptions.builder("invoice").build())) {
 *     System.out.println(flow.id() + " finished at " + flow.finishedAtMs());
 * }
 * }</pre>
 *
 * @param id Flow identifier
 * @param partitionKey partition the Flow belongs to
 * @param type Flow type
 * @param state terminal state the Flow finished in
 * @param createdAtMs creation timestamp in epoch milliseconds
 * @param finishedAtMs completion/terminal timestamp in epoch milliseconds
 * @param version Flow version when archived
 * @param className archive class of the pack
 * @param pack pack UUIDv7 identifier
 */
public record ArchivedFlowSummary(
        String id,
        String partitionKey,
        String type,
        String state,
        long createdAtMs,
        long finishedAtMs,
        long version,
        String className,
        String pack) {}
