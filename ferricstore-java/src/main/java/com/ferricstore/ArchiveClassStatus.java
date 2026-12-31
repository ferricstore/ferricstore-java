package com.ferricstore;

/**
 * Per-class statistics inside {@link ArchiveStatus} ({@code FLOW.ARCHIVE.STATUS}).
 *
 * <pre>{@code
 * for (ArchiveClassStatus cls : client.archiveStatus().classes()) {
 *     System.out.println(cls.className() + ": packs=" + cls.packs() + ", waiting=" + cls.waiting());
 * }
 * }</pre>
 *
 * @param className archive class name
 * @param packs number of stored packs in this class
 * @param flows number of Flows across stored packs in this class
 * @param bytes compressed bytes stored in S3 for this class
 * @param rawBytes uncompressed image bytes packed in this class
 * @param finishedFromMs earliest Flow finish timestamp in milliseconds, or {@code null} when empty
 * @param finishedToMs latest Flow finish timestamp in milliseconds, or {@code null} when empty
 * @param begun number of in-flight or unfinished begun packs
 * @param waiting number of ended Flows waiting on the leader to be archived
 * @param waitingBytes bytes on disk of Flows waiting to be archived
 * @param waitingSinceMs retention-expiry timestamp of the oldest waiting Flow, or {@code null} when
 *     none waits
 * @param unreadable number of waiting Flows whose local files could not be read
 */
public record ArchiveClassStatus(
        String className,
        long packs,
        long flows,
        long bytes,
        long rawBytes,
        Long finishedFromMs,
        Long finishedToMs,
        long begun,
        long waiting,
        long waitingBytes,
        Long waitingSinceMs,
        long unreadable) {}
