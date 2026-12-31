package com.ferricstore;

/**
 * You used a worker heartbeat pool command ({@code FLOW.WORKER_HEARTBEAT}, {@code
 * FLOW.WORKER_LEAVE}, or {@code FLOW.WORKERS}), and this server does not support worker heartbeats.
 *
 * <p>Worker heartbeats require {@code ferricstore2} 0.2.18 or newer (handshake capability {@code
 * worker_heartbeat}). On a native connection this is refused locally before anything is sent.
 *
 * <pre>{@code
 * try {
 *     client.listWorkers("render");
 * } catch (WorkerHeartbeatUnsupportedException older) {
 *     System.out.println("upgrade server: " + older.getMessage());
 * }
 * }</pre>
 */
public final class WorkerHeartbeatUnsupportedException extends FerricStoreException {
    private static final long serialVersionUID = 1L;

    /**
     * Makes the exception; the SDK throws this when the server lacks {@code worker_heartbeat}.
     *
     * @param message what is not supported
     */
    public WorkerHeartbeatUnsupportedException(String message) {
        super(message);
    }

    /**
     * Makes the exception wrapping an older server's refusal.
     *
     * @param message what is not supported
     * @param cause the underlying server refusal
     */
    public WorkerHeartbeatUnsupportedException(String message, Throwable cause) {
        super(message, cause);
    }
}
