package com.ferricstore;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Sends commands to a server and returns the answers. This is the part of the client that knows
 * about the network.
 *
 * <p>Most programs never use it: {@link FerricStoreClient#connect(String)} makes one. Write your
 * own to test code without a server, or to put logging, metrics or tracing around every command.
 * Your version should be safe to use from several threads if the client is.
 *
 * <p>Measure how long every command takes:
 *
 * <pre>{@code
 * CommandExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
 * CommandExecutor measured = args -> {
 *     long start = System.nanoTime();
 *     try {
 *         return connection.execute(args);
 *     } finally {
 *         System.out.println(args.get(0) + " took " + (System.nanoTime() - start) / 1_000 + " µs");
 *     }
 * };
 * FerricStoreClient orders = FerricStoreClient.fromExecutor(measured, new JsonCodec());
 * }</pre>
 *
 * @see FerricStoreClient#fromExecutor(CommandExecutor, Codec)
 */
@FunctionalInterface
public interface CommandExecutor {
    /**
     * Sends one command and waits for the answer.
     *
     * <pre>{@code
     * CommandExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
     * Object pong = connection.execute(List.of("PING"));
     * }</pre>
     *
     * @param args the command name and its arguments: text, numbers or {@code byte[]}
     * @return the answer as the server sent it: {@code byte[]}, a number, a list, a map or {@code
     *     null}
     * @throws FerricStoreException if the server refuses the command or cannot be reached
     */
    Object execute(List<Object> args);

    /**
     * Sends one command without waiting for the answer.
     *
     * <p>The transports of this SDK do this with non-blocking I/O. This default version calls
     * {@link #execute(List)} on the calling thread, so it does wait: write your own when your
     * executor wraps a slow connection.
     *
     * <pre>{@code
     * CommandExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
     * connection.executeAsync(List.of("PING"))
     *         .thenAccept(pong -> System.out.println("the server is up"));
     * }</pre>
     *
     * @param args the command name and its arguments
     * @return a future with the answer; it fails with a {@link FerricStoreException} when the
     *     server refuses the command
     */
    default CompletableFuture<Object> executeAsync(List<Object> args) {
        try {
            return CompletableFuture.completedFuture(execute(args));
        } catch (RuntimeException error) {
            return AsyncFutures.failed(error);
        }
    }

    /**
     * Runs an FQL1 query and waits for the answer. Use {@link FerricStoreClient#flowQuery(String,
     * Map)} instead, unless you write an executor yourself.
     *
     * <p>This default version sends the query as an ordinary {@code FLOW.QUERY} command. An
     * executor that wraps another one should pass the call on.
     *
     * <pre>{@code
     * CommandExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
     * Object answer = connection.flowQuery(
     *         "FROM runs WHERE run_id = @id RETURN RECORD", Map.of("id", "order-1001"));
     * }</pre>
     *
     * @param query the FQL1 text
     * @param params the values for the {@code @names} in the query; {@code null} for none
     * @return the answer as the server sent it
     * @throws FerricStoreException if the server refuses the query
     */
    default Object flowQuery(String query, Map<String, ?> params) {
        return AsyncFutures.await(
                flowQueryAsync(query, params), "Flow query was interrupted while waiting");
    }

    /**
     * Runs an FQL1 query without waiting for the answer. Use {@link
     * FerricStoreClient#flowQueryAsync(String, Map)} instead, unless you write an executor
     * yourself.
     *
     * <pre>{@code
     * CommandExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
     * CompletableFuture<Object> answer = connection.flowQueryAsync(
     *         "FROM runs WHERE run_id = @id RETURN RECORD", Map.of("id", "order-1001"));
     * }</pre>
     *
     * @param query the FQL1 text
     * @param params the values for the {@code @names} in the query; {@code null} for none
     * @return a future with the answer
     * @throws NullPointerException if the query, or the name or value of a parameter, is {@code
     *     null}
     */
    default CompletableFuture<Object> flowQueryAsync(String query, Map<String, ?> params) {
        Objects.requireNonNull(query, "query");
        Map<String, ?> effectiveParams = params == null ? Map.of() : params;
        List<Object> command = new ArrayList<>(3 + effectiveParams.size() * 2);
        command.add("FLOW.QUERY");
        command.add("FQL1");
        command.add(query);
        effectiveParams.forEach(
                (name, value) -> {
                    command.add(Objects.requireNonNull(name, "query parameter name"));
                    command.add(Objects.requireNonNull(value, "query parameter value"));
                });
        return executeAsync(command);
    }

    /**
     * Sends several commands together and returns their answers in the same order.
     *
     * <p>The commands are independent: one that is refused does not undo or stop the others. This
     * default version sends them one by one and stops at the first that fails; the transports of
     * this SDK send them in one go.
     *
     * <pre>{@code
     * CommandExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
     * List<Object> answers = connection.pipeline(List.of(
     *         List.of("SET", "stock:pen", "12"),
     *         List.of("SET", "stock:ink", "3")));
     * }</pre>
     *
     * @param commands the commands, each a name with its arguments
     * @return one answer for each command, in the order of the commands
     * @throws FerricStoreException if one of the commands is refused
     */
    default List<Object> pipeline(List<List<Object>> commands) {
        return commands.stream().map(this::execute).toList();
    }

    /**
     * Sends several commands together without waiting for the answers.
     *
     * <pre>{@code
     * CommandExecutor connection = NativeExecutor.connect("ferric://127.0.0.1:6388");
     * connection.pipelineAsync(List.of(
     *         List.of("SET", "stock:pen", "12"),
     *         List.of("SET", "stock:ink", "3")))
     *         .thenRun(() -> System.out.println("the stock is saved"));
     * }</pre>
     *
     * @param commands the commands, each a name with its arguments
     * @return a future with one answer for each command, in the order of the commands; it fails
     *     when one of them is refused
     */
    default CompletableFuture<List<Object>> pipelineAsync(List<List<Object>> commands) {
        Objects.requireNonNull(commands, "commands");
        return AsyncFutures.sequence(commands.stream().map(this::executeAsync).toList());
    }
}
