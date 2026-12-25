package com.ferricstore;

import java.util.List;
import java.util.Map;

/**
 * Reads and writes streams: logs of events that are kept, so readers can start anywhere and catch
 * up later.
 *
 * <p><strong>Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.</strong>
 *
 * <p>Every entry has an ID made of a time and a counter, such as {@code 1700000000000-0}, and a few
 * fields. Use a stream when several programs read the same events, or when a reader may be offline
 * for a while. For messages that only matter right now, use {@link FerricStorePubSub}. For work
 * with retries, use a Flow.
 *
 * <p>Field values are encoded by the client's {@link Codec} when you add them, but
 * <strong>everything you read is undecoded {@code byte[]}</strong>: decode a value with {@code
 * client.codec().decode((byte[]) value)}. An entry is a flat list: ID, field, value, field, value.
 *
 * <p>Record what happened to an order and read it back:
 *
 * <pre>{@code
 * StreamStore stream = client.stream();
 * stream.xadd("events:order-1001", "*", Map.of("status", "paid"));
 * stream.xadd("events:order-1001", "*", Map.of("status", "shipped"));
 * for (Object item : stream.xrange("events:order-1001", "-", "+")) {
 *     List<?> entry = (List<?>) item;
 *     String id = new String((byte[]) entry.get(0), StandardCharsets.UTF_8);
 *     System.out.println(id + ": " + client.codec().decode((byte[]) entry.get(2)));
 * }
 * }</pre>
 */
public final class StreamStore {
    private final FerricStoreClient client;

    StreamStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Adds an entry to the end of a stream.
     *
     * <pre>{@code
     * client.stream().xadd("events:orders", "*", Map.of("order_id", "order-1001", "status", "paid"));
     * }</pre>
     *
     * @param key the stream; created when it does not exist
     * @param id {@code "*"} lets the server choose the ID, which is almost always right; an ID of
     *     your own must be higher than the last one
     * @param fields what to store, at least one field; the values are encoded by the client's codec
     * @return the ID of the entry as {@code byte[]}
     * @throws IllegalArgumentException if {@code fields} is empty
     * @throws FerricStoreException if your own ID is not higher than the last one
     */
    public Object xadd(String key, String id, Map<String, ?> fields) {
        return xadd(key, fields, XAddOptions.builder().id(id).build());
    }

    /**
     * Adds an entry and, if you want, removes the oldest entries in the same step.
     *
     * <p>Keep the last ten thousand readings of a sensor:
     *
     * <pre>{@code
     * client.stream().xadd("sensor:42", Map.of("celsius", 21.5),
     *         XAddOptions.builder().maxlen(10_000).build());
     * }</pre>
     *
     * @param key the stream; created when it does not exist, unless the options say otherwise
     * @param fields what to store, at least one field; the values are encoded by the client's codec
     * @param options the ID and how much to keep; see {@link XAddOptions}
     * @return the ID of the entry as {@code byte[]}, or {@code null} when the stream does not exist
     *     and {@code noMkStream} is set
     * @throws IllegalArgumentException if {@code fields} is empty
     */
    public Object xadd(String key, Map<String, ?> fields, XAddOptions options) {
        if (fields == null || fields.isEmpty()) {
            throw new IllegalArgumentException("XADD requires at least one field/value pair");
        }
        java.util.Objects.requireNonNull(options, "XADD options");
        List<Object> args = CommandArgs.args("XADD", key);
        if (options.noMkStream()) {
            args.add("NOMKSTREAM");
        }
        if (options.maxlen() != null) {
            args.add("MAXLEN");
            if (options.approximate()) {
                args.add("~");
            }
            args.add(options.maxlen());
        } else if (options.minid() != null) {
            args.add("MINID");
            if (options.approximate()) {
                args.add("~");
            }
            args.add(options.minid());
        }
        args.add(options.id());
        fields.forEach(
                (field, value) -> {
                    args.add(field);
                    args.add(client.codec().encode(value));
                });
        return client.command(args);
    }

    /**
     * Counts the entries of a stream.
     *
     * <pre>{@code
     * long events = client.stream().xlen("events:orders");
     * }</pre>
     *
     * @param key the stream
     * @return the number of entries, or 0 when the stream does not exist
     */
    public long xlen(String key) {
        return Resp.number(client.command("XLEN", key));
    }

    /**
     * Reads the entries between two IDs, oldest first.
     *
     * <pre>{@code
     * List<Object> all = client.stream().xrange("events:order-1001", "-", "+");
     * }</pre>
     *
     * @param key the stream
     * @param start the first ID, included; {@code "-"} for the beginning. A time in milliseconds
     *     works too
     * @param end the last ID, included; {@code "+"} for the end
     * @return one flat list per entry (ID, field, value, ...), all undecoded; empty when there are
     *     none
     */
    public List<Object> xrange(String key, String start, String end) {
        return xrange(key, start, end, new Object[0]);
    }

    /**
     * Reads the entries between two IDs, oldest first, up to a number of them.
     *
     * <p>The first hundred events since midnight:
     *
     * <pre>{@code
     * String midnight = String.valueOf(
     *         LocalDate.now(ZoneOffset.UTC).atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli());
     * List<Object> today = client.stream().xrange("events:orders", midnight, "+", "COUNT", 100);
     * }</pre>
     *
     * @param key the stream
     * @param start the first ID, included; {@code "-"} for the beginning
     * @param end the last ID, included; {@code "+"} for the end
     * @param options {@code "COUNT", number} for the most entries to return
     * @return one flat list per entry (ID, field, value, ...), all undecoded; empty when there are
     *     none
     */
    public List<Object> xrange(String key, String start, String end, Object... options) {
        List<Object> args = CommandArgs.args("XRANGE", key, start, end);
        args.addAll(List.of(options));
        return Resp.list(client.command(args));
    }

    /**
     * Reads the entries between two IDs, newest first.
     *
     * <p>Note the order of the arguments: the later ID comes first.
     *
     * <p>The last event of an order:
     *
     * <pre>{@code
     * List<Object> last = client.stream().xrevrange("events:order-1001", "+", "-", "COUNT", 1);
     * }</pre>
     *
     * @param key the stream
     * @param end the latest ID, included; {@code "+"} for the end
     * @param start the earliest ID, included; {@code "-"} for the beginning
     * @param options {@code "COUNT", number} for the most entries to return
     * @return one flat list per entry (ID, field, value, ...), all undecoded; empty when there are
     *     none
     */
    public List<Object> xrevrange(String key, String end, String start, Object... options) {
        List<Object> args = CommandArgs.args("XREVRANGE", key, end, start);
        args.addAll(List.of(options));
        return Resp.list(client.command(args));
    }

    /**
     * Reads the entries after an ID, and can wait for new ones.
     *
     * <p>Every caller sees every entry. To share the entries among several workers, use {@link
     * #xreadgroup}.
     *
     * <p>Follow a stream, starting with new entries:
     *
     * <pre>{@code
     * String last = "$";
     * while (running()) {
     *     List<?> answer = (List<?>) client.stream().xread(Map.of("events:orders", last), 100, 5_000L);
     *     if (answer != null) {
     *         last = handleEntries(answer); // the ID of the last entry handled
     *     }
     * }
     * }</pre>
     *
     * @param streams for each stream the ID to read after: {@code "0"} for everything, {@code "$"}
     *     for entries added from now on. All streams must be in one hash slot
     * @param count the most entries per stream; {@code null} for no limit
     * @param blockMs how long to wait when there is nothing yet, in milliseconds; 0 waits without
     *     end, {@code null} does not wait
     * @return a list with one {@code [key, entries]} pair per stream that has entries, undecoded;
     *     when there are none, an empty list without {@code blockMs} and {@code null} after waiting
     * @throws IllegalArgumentException if {@code streams} is empty or the keys are in different
     *     hash slots
     */
    public Object xread(Map<String, String> streams, Integer count, Long blockMs) {
        List<Object> args = CommandArgs.args("XREAD");
        CommandArgs.append(args, "COUNT", count);
        CommandArgs.append(args, "BLOCK", blockMs);
        appendStreams(args, streams);
        return client.command(args);
    }

    /**
     * Removes the oldest entries of a stream.
     *
     * <pre>{@code
     * client.stream().xtrim("events:orders", "MAXLEN", 100_000);
     * }</pre>
     *
     * @param key the stream
     * @param options {@code "MAXLEN", number} to keep that many entries, or {@code "MINID", id} to
     *     remove everything before an ID
     * @return how many entries were removed, as a {@code Long}
     */
    public Object xtrim(String key, Object... options) {
        List<Object> args = CommandArgs.args("XTRIM", key);
        args.addAll(List.of(options));
        return client.command(args);
    }

    /**
     * Removes single entries.
     *
     * <p>Remove an event that contained personal data by mistake:
     *
     * <pre>{@code
     * client.stream().xdel("events:orders", "1700000000000-0");
     * }</pre>
     *
     * @param key the stream
     * @param ids the IDs of the entries
     * @return how many of them existed
     */
    public long xdel(String key, String... ids) {
        List<Object> args = CommandArgs.args("XDEL", key);
        args.addAll(List.of(ids));
        return Resp.number(client.command(args));
    }

    /**
     * Describes a stream: its length, its first and last entry and the number of consumer groups.
     *
     * <pre>{@code
     * Map<?, ?> info = (Map<?, ?>) client.stream().xinfo("STREAM", "events:orders");
     * Object entries = info.get("length");
     * }</pre>
     *
     * @param subcommand {@code STREAM}
     * @param key the stream
     * @param options further arguments, sent as they are; normally none
     * @return a map with {@code length}, {@code first-entry}, {@code last-entry}, {@code
     *     last-generated-id} and {@code groups}
     */
    public Object xinfo(String subcommand, String key, Object... options) {
        List<Object> args = CommandArgs.args("XINFO", subcommand, key);
        args.addAll(List.of(options));
        return client.command(args);
    }

    /**
     * Creates a consumer group, so several workers can share the entries of a stream.
     *
     * <p>Create the group when the program starts, also when the stream is still empty:
     *
     * <pre>{@code
     * client.stream().xgroup("CREATE", "events:orders", "mailers", "0", "MKSTREAM");
     * }</pre>
     *
     * @param subcommand {@code CREATE}; other subcommands need a server that supports them
     * @param key the stream
     * @param group a name for the group
     * @param options where to start, {@code "0"} for all entries or {@code "$"} for new ones, and
     *     {@code "MKSTREAM"} to create a missing stream
     * @return {@code OK} as {@code byte[]}
     * @throws FerricStoreException if the group exists. The message starts with {@code BUSYGROUP},
     *     and the type is {@link OverloadedException} on the native protocol although the server is
     *     not overloaded: do not retry, the group is ready to use
     */
    public Object xgroup(String subcommand, String key, String group, Object... options) {
        List<Object> args = CommandArgs.args("XGROUP", subcommand, key, group);
        args.addAll(List.of(options));
        return client.command(args);
    }

    /**
     * Reads entries for one worker of a consumer group; each entry goes to one worker only.
     *
     * <p>An entry stays "pending" for that worker until {@link #xack} confirms it. After a restart,
     * read your own pending entries again with the ID {@code "0"} before you ask for new ones.
     * Another worker does not get them by itself. When a crashed worker's tasks must move to
     * another one, use Flows, which have a lease for that.
     *
     * <p>Send an e-mail for each new order and confirm it:
     *
     * <pre>{@code
     * Object answer = client.stream()
     *         .xreadgroup("mailers", "mailer-1", Map.of("events:orders", ">"), 10, 5_000L, false);
     * for (String id : sendMails(answer)) {
     *     client.stream().xack("events:orders", "mailers", id);
     * }
     * }</pre>
     *
     * @param group the group, created with {@link #xgroup}
     * @param consumer a name for this worker that stays the same after a restart
     * @param streams for each stream {@code ">"} for entries nobody has read yet, or {@code "0"}
     *     for this worker's own pending entries. All streams must be in one hash slot
     * @param count the most entries per stream; {@code null} for no limit
     * @param blockMs how long to wait when there is nothing yet, in milliseconds; {@code null} does
     *     not wait
     * @param noAck {@code false}. FerricStore 0.12 refuses {@code true} with a syntax error
     * @return a list with one {@code [key, entries]} pair per stream, undecoded; {@code null} when
     *     the waiting time ran out
     * @throws IllegalArgumentException if {@code streams} is empty or the keys are in different
     *     hash slots
     */
    public Object xreadgroup(
            String group,
            String consumer,
            Map<String, String> streams,
            Integer count,
            Long blockMs,
            boolean noAck) {
        List<Object> args = CommandArgs.args("XREADGROUP", "GROUP", group, consumer);
        CommandArgs.append(args, "COUNT", count);
        CommandArgs.append(args, "BLOCK", blockMs);
        if (noAck) {
            args.add("NOACK");
        }
        appendStreams(args, streams);
        return client.command(args);
    }

    /**
     * Confirms that entries are done, so the group does not keep them for the worker any more.
     *
     * <pre>{@code
     * client.stream().xack("events:orders", "mailers", "1700000000000-0");
     * }</pre>
     *
     * @param key the stream
     * @param group the consumer group
     * @param ids the IDs of the entries that are done
     * @return how many were pending until now
     */
    public long xack(String key, String group, String... ids) {
        List<Object> args = CommandArgs.args("XACK", key, group);
        args.addAll(List.of(ids));
        return Resp.number(client.command(args));
    }

    private static void appendStreams(List<Object> args, Map<String, String> streams) {
        if (streams == null || streams.isEmpty()) {
            throw new IllegalArgumentException("stream read requires at least one stream");
        }
        HashSlot.requireSame("stream read", List.copyOf(streams.keySet()));
        args.add("STREAMS");
        args.addAll(streams.keySet());
        args.addAll(streams.values());
    }
}
