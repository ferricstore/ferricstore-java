package com.ferricstore;

/**
 * Says that an executor can open connections for one user alone, which transactions and Pub/Sub
 * need.
 *
 * <p>{@link NativeExecutor} has this and {@link HttpExecutor} does not. Add it to your own {@link
 * CommandExecutor} when {@link FerricStoreClient#transaction()} and {@link
 * FerricStoreClient#pubsubSession()} should work through it.
 *
 * <p>Log commands, and still allow transactions:
 *
 * <pre>{@code
 * record LoggingExecutor(NativeExecutor connection)
 *         implements CommandExecutor, SessionExecutorFactory {
 *     @Override
 *     public Object execute(List<Object> args) {
 *         System.out.println(args.get(0));
 *         return connection.execute(args);
 *     }
 *
 *     @Override
 *     public SessionCommandExecutor openSession() {
 *         return connection.openSession();
 *     }
 * }
 * }</pre>
 */
@FunctionalInterface
public interface SessionExecutorFactory {
    /**
     * Opens a new connection with the same address and sign-in.
     *
     * <pre>{@code
     * try (NativeExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
     *         SessionCommandExecutor session = connection.openSession()) {
     *     session.execute(List.of("PING"));
     * }
     * }</pre>
     *
     * @return the session; close it when you are done
     * @throws FerricStoreException if the server cannot be reached or refuses the sign-in
     */
    SessionCommandExecutor openSession();
}
