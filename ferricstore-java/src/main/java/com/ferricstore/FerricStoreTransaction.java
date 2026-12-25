package com.ferricstore;

import java.util.List;
import java.util.Objects;

/**
 * Runs several key-value commands as one: other clients see all of the changes or none of them.
 *
 * <p><strong>Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.</strong> It also
 * needs the native protocol ({@code ferric://}), because the server keeps the transaction on one
 * connection. Every transaction opens a connection of its own and can be executed once.
 *
 * <p>Commands are not carried out when you add them: they wait in a queue until {@link #execute()}.
 * So you cannot use the answer of one command in the next. For that, read first with a watched key
 * ({@link FerricStoreClient#transaction(List)}), or use {@link FerricStoreClient#cas(String,
 * Object, Object, Long)}. All keys must be in the same hash slot: give them a common part in
 * braces, such as <code>{order-1001}:total</code>.
 *
 * <p>Move an order from one list to another, so no one ever sees it in both or in neither:
 *
 * <pre>{@code
 * try (FerricStoreTransaction move = client.transaction()) {
 *     move.command("SREM", "{orders}:open", "order-1001");
 *     move.command("SADD", "{orders}:shipped", "order-1001");
 *     move.execute();
 * }
 * }</pre>
 *
 * @see FerricStoreClient#transaction()
 */
public final class FerricStoreTransaction implements AutoCloseable {
    private final SessionCommandExecutor executor;
    private final FerricStoreClient client;
    private boolean active = true;
    private boolean aborted;

    FerricStoreTransaction(SessionExecutorFactory factory, Codec codec, List<String> watchKeys) {
        executor = Objects.requireNonNull(factory.openSession(), "session executor");
        client = FerricStoreClient.fromExecutor(executor, codec);
        try {
            if (!watchKeys.isEmpty()) {
                HashSlot.requireSame("WATCH", watchKeys);
                List<Object> watch = CommandArgs.args("WATCH");
                watch.addAll(watchKeys);
                executor.execute(watch);
            }
            Object response = executor.execute(List.of("MULTI"));
            if (!CommandArgs.ok(response)) {
                throw new FerricStoreException("MULTI response must be OK");
            }
        } catch (RuntimeException error) {
            executor.close();
            throw error;
        }
    }

    /**
     * A client whose commands go into this transaction, for methods that give back the plain
     * answer.
     *
     * <p><strong>Most typed methods do not work here.</strong> A queued command answers {@code
     * QUEUED} in place of its result, so a method that expects a number, such as {@code kv().incr},
     * throws although its command was queued. {@link #command(Object...)} has no such trouble;
     * prefer it.
     *
     * <pre>{@code
     * try (FerricStoreTransaction sale = client.transaction()) {
     *     sale.client().command("DECR", "{pen}:stock");
     *     sale.client().command("INCR", "{pen}:sold");
     *     sale.execute();
     * }
     * }</pre>
     *
     * @return the client of this transaction; it stops working after {@link #execute()} or {@link
     *     #discard()}
     * @throws IllegalStateException if the transaction has ended
     */
    public FerricStoreClient client() {
        requireActive();
        return client;
    }

    /**
     * Adds one command to the transaction. It is carried out by {@link #execute()}.
     *
     * <p>Values are sent as they are: the client's codec is not used, so encode a value of your own
     * first with {@code client.codec().encode(value)}.
     *
     * <pre>{@code
     * try (FerricStoreTransaction sale = client.transaction()) {
     *     sale.command("DECR", "{pen}:stock").command("INCR", "{pen}:sold");
     *     List<Object> stockAndSold = sale.execute();
     * }
     * }</pre>
     *
     * @param args the command name and its arguments
     * @return this transaction
     * @throws InvalidCommandException if the server does not accept the command, for example
     *     because an argument is missing; the transaction has then ended and nothing is changed
     * @throws IllegalStateException if the transaction has ended
     */
    public FerricStoreTransaction command(Object... args) {
        return command(List.of(args));
    }

    /**
     * Adds one command to the transaction, given as a list; the same as {@link
     * #command(Object...)}.
     *
     * <pre>{@code
     * try (FerricStoreTransaction sale = client.transaction()) {
     *     for (String article : List.of("pen", "ink")) {
     *         sale.command(List.of("DECR", "{shop}:stock:" + article));
     *     }
     *     sale.execute();
     * }
     * }</pre>
     *
     * @param args the command name and its arguments
     * @return this transaction
     * @throws InvalidCommandException if the server does not accept the command; the transaction
     *     has then ended and nothing is changed
     * @throws IllegalStateException if the transaction has ended
     */
    public FerricStoreTransaction command(List<Object> args) {
        requireActive();
        try {
            Object response = executor.execute(args);
            if (!"QUEUED".equalsIgnoreCase(Resp.string(response))) {
                throw new FerricStoreException("transaction command response must be QUEUED");
            }
            return this;
        } catch (RuntimeException error) {
            active = false;
            try {
                executor.close();
            } catch (RuntimeException closeError) {
                error.addSuppressed(closeError);
            }
            throw error;
        }
    }

    /**
     * Carries out the queued commands as one step and closes the connection.
     *
     * <p><strong>An empty list means that nothing was done</strong>, because another client changed
     * a watched key, and {@link #aborted()} is {@code true} then: read the key again and retry with
     * a new transaction. A command that fails while the transaction runs, for example {@code INCR}
     * on text, does not stop the others: its place in the list holds a map with the key {@code
     * error}.
     *
     * <p>Take one pen from the stock, and try again when someone else was faster:
     *
     * <pre>{@code
     * List<Object> answers;
     * do {
     *     try (FerricStoreTransaction sale = client.transaction(List.of("{pen}:stock"))) {
     *         sale.command("DECR", "{pen}:stock").command("INCR", "{pen}:sold");
     *         answers = sale.execute();
     *     }
     * } while (answers.isEmpty());
     * }</pre>
     *
     * @return one undecoded answer for each command, in order; empty when a watched key had changed
     * @throws IllegalStateException if the transaction has ended already
     */
    @SuppressWarnings("PMD.UseTryWithResources")
    public List<Object> execute() {
        requireActive();
        active = false;
        try {
            Object answers = executor.execute(List.of("EXEC"));
            aborted = answers == null;
            return Resp.list(answers);
        } finally {
            executor.close();
        }
    }

    /**
     * Throws the queued commands away and closes the connection. {@link #close()} does the same for
     * a transaction that was not executed.
     *
     * <pre>{@code
     * try (FerricStoreTransaction sale = client.transaction()) {
     *     sale.command("DECR", "{pen}:stock");
     *     if (customerEmail.isBlank()) {
     *         sale.discard();
     *         return;
     *     }
     *     sale.execute();
     * }
     * }</pre>
     *
     * @throws IllegalStateException if the transaction has ended already
     */
    @SuppressWarnings("PMD.UseTryWithResources")
    public void discard() {
        requireActive();
        active = false;
        try {
            Object response = executor.execute(List.of("DISCARD"));
            if (!CommandArgs.ok(response)) {
                throw new FerricStoreException("DISCARD response must be OK");
            }
        } finally {
            executor.close();
        }
    }

    /** Ends the transaction. When it was not executed, the queued commands are thrown away. */
    @Override
    public void close() {
        if (active) {
            discard();
        }
    }

    /**
     * Tells whether {@link #execute()} did nothing because another client had changed a watched
     * key.
     *
     * <pre>{@code
     * try (FerricStoreTransaction sale = client.transaction(List.of("stock:mug"))) {
     *     sale.command("SET", "stock:mug", "4");
     *     sale.execute();
     *     if (sale.aborted()) {
     *         System.out.println("someone else was faster");
     *     }
     * }
     * }</pre>
     *
     * @return {@code true} when the queued commands were not carried out for this reason; {@code
     *     false} before {@link #execute()}
     */
    public boolean aborted() {
        return aborted;
    }

    private void requireActive() {
        if (!active) {
            throw new IllegalStateException("transaction is no longer active");
        }
    }
}
