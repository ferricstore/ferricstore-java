package com.ferricstore;

/**
 * You used an S3 Flow archive command ({@code FLOW.ARCHIVE.*}) or a policy {@code ARCHIVE} class,
 * and this server does not support S3 Flow archive.
 *
 * <p>S3 Flow archive requires {@code ferricstore2} 0.2.18 or newer (handshake capability {@code
 * flow_archive}). On a native connection this is refused locally before anything is sent.
 *
 * <pre>{@code
 * try {
 *     client.archiveStatus();
 * } catch (FlowArchiveUnsupportedException older) {
 *     System.out.println("upgrade server: " + older.getMessage());
 * }
 * }</pre>
 */
public final class FlowArchiveUnsupportedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK throws this when the server lacks {@code flow_archive}.
     *
     * @param message what is not supported
     */
    public FlowArchiveUnsupportedException(String message) {
        super(message);
    }

    /**
     * Makes the exception wrapping an older server's refusal.
     *
     * @param message what is not supported
     * @param cause the underlying server refusal
     */
    public FlowArchiveUnsupportedException(String message, Throwable cause) {
        super(message, cause);
    }
}
