package com.ferricstore;

import java.util.List;
import java.util.Objects;

/**
 * A Flow returned by {@link FerricStoreClient#archiveGet(ArchiveGetOptions)} or {@link
 * FerricStoreClient#archiveRestore(ArchiveRestoreOptions)}.
 *
 * <pre>{@code
 * ArchivedFlow invoice = client.archiveGet(ArchiveGetOptions.builder("invoice-7")
 *         .partitionKey("acme")
 *         .history(1)
 *         .build());
 * if (invoice != null) {
 *     System.out.println(invoice.flow().state() + " in " + invoice.archive().pack());
 * }
 * }</pre>
 *
 * @param flow the Flow record, with payload, error, and values decoded by the client's {@link
 *     Codec}
 * @param result the terminal result decoded by the client's {@link Codec}, or {@code null} when
 *     absent or omitted
 * @param archive the S3 class, pack identifier, and any unreadable newer packs
 * @param history trailing history events when requested via {@link
 *     ArchiveGetOptions.Builder#history(int)}; {@code null} when not requested or on restore
 */
public record ArchivedFlow(
        FlowRecord flow, Object result, ArchiveLocation archive, List<Object> history) {
    /** Validates {@code flow} and {@code archive}, and defensively copies {@code history}. */
    public ArchivedFlow {
        Objects.requireNonNull(flow, "flow");
        Objects.requireNonNull(archive, "archive");
        history = history == null ? null : ImmutableCopies.list(history);
    }

    /**
     * Creates an {@link ArchivedFlow} without a decoded terminal result.
     *
     * <pre>{@code
     * ArchiveLocation loc = new ArchiveLocation("audit", "01a2c9ff-03c6-7d45-8cef-054731c16be8",
     *         List.of());
     * FlowRecord flow = new FlowRecord("invoice-7", "invoice", "completed", "acme", null,
     *         null, 1, 3, null, "invoice-7", null, Map.of(), Map.of(), Map.of());
     * ArchivedFlow archived = new ArchivedFlow(flow, loc, null);
     * }</pre>
     *
     * @param flow the Flow record
     * @param archive the archive location
     * @param history optional history events, or {@code null}
     */
    public ArchivedFlow(FlowRecord flow, ArchiveLocation archive, List<Object> history) {
        this(flow, null, archive, history);
    }
}
