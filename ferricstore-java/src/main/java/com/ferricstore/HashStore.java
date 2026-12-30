package com.ferricstore;

import java.util.List;
import java.util.Map;

/**
 * Reads and writes hashes: one key that holds many named fields, such as a profile or a shopping
 * cart.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>A hash lets you change one field without reading and writing the whole object, so two programs
 * can change different fields at the same time. Use {@link KeyValueStore} when you always read and
 * write the object as a whole.
 *
 * <p>Field values go through the client's {@link Codec}; field names do not. The server sends field
 * names back as {@code byte[]}, see {@link #hgetall}. Methods that return {@code Object} give the
 * server's answer as it is, not decoded.
 *
 * <p>A shopping cart with one field per product:
 *
 * <pre>{@code
 * HashStore carts = client.hash();
 * carts.hset("cart:ada", Map.of("apple", 3, "pear", 1));
 * carts.hincrBy("cart:ada", "apple", 2);
 * Object apples = carts.hget("cart:ada", "apple"); // 5
 * client.kv().expire("cart:ada", 86_400);
 * }</pre>
 */
public final class HashStore {
    private final FerricStoreClient client;

    HashStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Writes one or more fields and leaves the other fields as they are.
     *
     * <pre>{@code
     * client.hash().hset("customer:7", Map.of("name", "Ada", "plan", "pro"));
     * }</pre>
     *
     * @param key the hash; created when it does not exist
     * @param entries the values by field name, encoded by the client's codec
     * @return how many fields are new; 0 when all of them existed and were overwritten
     * @throws FerricStoreException if the key holds another kind of data
     */
    public long hset(String key, Map<String, ?> entries) {
        List<Object> args = CommandArgs.args("HSET", key);
        entries.forEach(
                (field, value) -> {
                    args.add(field);
                    args.add(client.codec().encode(value));
                });
        return Resp.number(client.command(args));
    }

    /**
     * Reads one field.
     *
     * <pre>{@code
     * Object plan = client.hash().hget("customer:7", "plan");
     * }</pre>
     *
     * @param key the hash
     * @param field the field name
     * @return the decoded value, or {@code null} when the hash or the field does not exist
     */
    public Object hget(String key, String field) {
        Object value = client.command("HGET", key, field);
        return value instanceof byte[] bytes ? client.codec().decode(bytes) : value;
    }

    /**
     * Reads several fields in one round trip.
     *
     * <pre>{@code
     * List<Object> nameAndPlan = client.hash().hmget("customer:7", "name", "plan");
     * }</pre>
     *
     * @param key the hash
     * @param fields the field names
     * @return one decoded value per field, in the same order; {@code null} for a field that does
     *     not exist
     */
    public List<Object> hmget(String key, String... fields) {
        List<Object> args = CommandArgs.args("HMGET", key);
        args.addAll(List.of(fields));
        return Resp.list(client.command(args)).stream().map(this::decode).toList();
    }

    /**
     * Removes fields. The key itself disappears with its last field.
     *
     * <pre>{@code
     * client.hash().hdel("cart:ada", "pear");
     * }</pre>
     *
     * @param key the hash
     * @param fields the field names
     * @return how many of them existed
     */
    public long hdel(String key, String... fields) {
        List<Object> args = CommandArgs.args("HDEL", key);
        args.addAll(List.of(fields));
        return Resp.number(client.command(args));
    }

    /**
     * Reads the whole hash.
     *
     * <p><strong>The field names in the map are {@code byte[]}, not text,</strong> so {@code
     * map.get("plan")} finds nothing. Go through the entries as below, or read known fields with
     * {@link #hmget}.
     *
     * <pre>{@code
     * Map<String, Object> customer = new HashMap<>();
     * client.hash().hgetall("customer:7").forEach((name, value) ->
     *         customer.put(new String((byte[]) name, StandardCharsets.UTF_8), value));
     * }</pre>
     *
     * @param key the hash
     * @return the decoded values by field name; empty when the hash does not exist
     */
    public Map<Object, Object> hgetall(String key) {
        Object response = client.command("HGETALL", key);
        Map<Object, Object> decoded = new java.util.LinkedHashMap<>();
        if (response instanceof Map<?, ?> map) {
            map.forEach((field, value) -> decoded.put(field, decode(value)));
            return decoded;
        }
        List<Object> values = Resp.list(response);
        if (values.size() % 2 != 0) {
            throw new FerricStoreException("HGETALL response must contain field/value pairs");
        }
        for (int index = 0; index < values.size(); index += 2) {
            decoded.put(values.get(index), decode(values.get(index + 1)));
        }
        return decoded;
    }

    /**
     * Tells whether a hash has a field.
     *
     * <pre>{@code
     * boolean inCart = client.hash().hexists("cart:ada", "apple");
     * }</pre>
     *
     * @param key the hash
     * @param field the field name
     * @return {@code true} when the field exists
     */
    public boolean hexists(String key, String field) {
        return Resp.number(client.command("HEXISTS", key, field)) == 1;
    }

    /**
     * Lists the field names of a hash.
     *
     * <pre>{@code
     * for (Object field : client.hash().hkeys("cart:ada")) {
     *     System.out.println(new String((byte[]) field, StandardCharsets.UTF_8));
     * }
     * }</pre>
     *
     * @param key the hash
     * @return the field names as {@code byte[]}; empty when the hash does not exist
     */
    public List<Object> hkeys(String key) {
        return Resp.list(client.command("HKEYS", key));
    }

    /**
     * Lists the values of a hash, without their names.
     *
     * <p>Count the pieces in a cart:
     *
     * <pre>{@code
     * int pieces = client.hash().hvals("cart:ada").stream().mapToInt(n -> (Integer) n).sum();
     * }</pre>
     *
     * @param key the hash
     * @return the decoded values; empty when the hash does not exist
     */
    public List<Object> hvals(String key) {
        return Resp.list(client.command("HVALS", key)).stream().map(this::decode).toList();
    }

    /**
     * Counts the fields of a hash.
     *
     * <pre>{@code
     * long differentProducts = client.hash().hlen("cart:ada");
     * }</pre>
     *
     * @param key the hash
     * @return the number of fields, or 0 when the hash does not exist
     */
    public long hlen(String key) {
        return Resp.number(client.command("HLEN", key));
    }

    /**
     * Adds an amount to a number in a field, safely with many programs counting at once.
     *
     * <pre>{@code
     * long apples = client.hash().hincrBy("cart:ada", "apple", 1);
     * }</pre>
     *
     * @param key the hash
     * @param field the field name; a missing one starts at 0
     * @param value how much to add; may be negative
     * @return the new value
     * @throws FerricStoreException if the field holds something that is not a whole number
     */
    public long hincrBy(String key, String field, long value) {
        return Resp.number(client.command("HINCRBY", key, field, value));
    }

    /**
     * Adds a decimal amount to a number in a field.
     *
     * <pre>{@code
     * double gpuHours = client.hash().hincrByFloat("usage:tenant-a", "gpu-hours", 0.25);
     * }</pre>
     *
     * @param key the hash
     * @param field the field name; a missing one starts at 0
     * @param value how much to add; may be negative
     * @return the new value
     * @throws FerricStoreException if the field holds something that is not a number
     */
    public double hincrByFloat(String key, String field, double value) {
        return Resp.decimal(client.command("HINCRBYFLOAT", key, field, value));
    }

    /**
     * Writes a field only when it does not exist yet.
     *
     * <p>Keep the time of the first visit, not the last:
     *
     * <pre>{@code
     * client.hash().hsetnx("customer:7", "first-visit", "2026-03-01");
     * }</pre>
     *
     * @param key the hash
     * @param field the field name
     * @param value the value, encoded by the client's codec
     * @return {@code true} when written, {@code false} when the field already existed
     */
    public boolean hsetnx(String key, String field, Object value) {
        return Resp.number(client.command("HSETNX", key, field, client.codec().encode(value))) == 1;
    }

    /**
     * Returns the size of a field's stored value in bytes.
     *
     * <pre>{@code
     * long bytes = client.hash().hstrlen("customer:7", "notes");
     * }</pre>
     *
     * @param key the hash
     * @param field the field name
     * @return the size of the encoded value, or 0 when the field does not exist
     */
    public long hstrlen(String key, String field) {
        return Resp.number(client.command("HSTRLEN", key, field));
    }

    /**
     * Picks fields at random.
     *
     * <p>Show one product of the day:
     *
     * <pre>{@code
     * byte[] product = (byte[]) client.hash().hrandfield("products");
     * }</pre>
     *
     * @param key the hash
     * @param options nothing for one field; {@code count} for several; {@code count, "WITHVALUES"}
     *     to get their values too
     * @return one field name as {@code byte[]}, or {@code null} when the hash does not exist; with
     *     a count, a list of field names, each followed by its undecoded value if you asked for
     *     values
     */
    public Object hrandfield(String key, Object... options) {
        return raw("HRANDFIELD", key, options);
    }

    /**
     * Goes through a large hash in small steps.
     *
     * <p>Call it with 0 first and then with the cursor from each answer, until that cursor is 0
     * again.
     *
     * <pre>{@code
     * long cursor = 0;
     * do {
     *     List<?> page = (List<?>) client.hash().hscan("prices", cursor, "COUNT", 500);
     *     importPrices((List<?>) page.get(1)); // name, value, name, value, ...
     *     cursor = Long.parseLong(new String((byte[]) page.get(0), StandardCharsets.UTF_8));
     * } while (cursor != 0);
     * }</pre>
     *
     * @param key the hash
     * @param cursor 0 to start, then the cursor from the last answer
     * @param options {@code "MATCH", pattern} to filter field names, {@code "COUNT", number} for
     *     the size of a step
     * @return a list of two: the next cursor as {@code byte[]}, and a list with names and undecoded
     *     values in turn
     */
    public Object hscan(String key, long cursor, Object... options) {
        List<Object> args = CommandArgs.args("HSCAN", key, cursor);
        args.addAll(List.of(options));
        return client.command(args);
    }

    /**
     * Returns how many seconds each field has left.
     *
     * <pre>{@code
     * List<?> seconds = (List<?>) client.hash().httl("devices:ada", "phone");
     * }</pre>
     *
     * @param key the hash
     * @param fields the field names, at least one
     * @return a list with one number per field: the seconds left, -1 when the field never expires,
     *     -2 when it does not exist
     * @throws IllegalArgumentException if no field is given
     */
    public Object httl(String key, String... fields) {
        return fieldCommand("HTTL", key, null, fields);
    }

    /**
     * Returns how many milliseconds each field has left.
     *
     * <pre>{@code
     * List<?> milliseconds = (List<?>) client.hash().hpttl("devices:ada", "phone");
     * }</pre>
     *
     * @param key the hash
     * @param fields the field names, at least one
     * @return a list with one number per field: the milliseconds left, -1 when the field never
     *     expires, -2 when it does not exist
     * @throws IllegalArgumentException if no field is given
     */
    public Object hpttl(String key, String... fields) {
        return fieldCommand("HPTTL", key, null, fields);
    }

    /**
     * Removes the expiry time of fields, so they stay until you delete them.
     *
     * <pre>{@code
     * client.hash().hpersist("devices:ada", "phone");
     * }</pre>
     *
     * @param key the hash
     * @param fields the field names, at least one
     * @return a list with one number per field: 1 when an expiry was removed, -1 when the field had
     *     none, -2 when it does not exist
     * @throws IllegalArgumentException if no field is given
     */
    public Object hpersist(String key, String... fields) {
        return fieldCommand("HPERSIST", key, null, fields);
    }

    /**
     * Makes single fields disappear after a number of seconds, while the rest of the hash stays.
     *
     * <p>Forget a device that has not been seen for a day:
     *
     * <pre>{@code
     * client.hash().hexpire("devices:ada", 86_400, "phone");
     * }</pre>
     *
     * @param key the hash
     * @param seconds how long to keep the fields from now
     * @param fields the field names, at least one
     * @return a list with one number per field: 1 when set, -2 when the field does not exist
     * @throws IllegalArgumentException if no field is given
     */
    public Object hexpire(String key, long seconds, String... fields) {
        return fieldCommand("HEXPIRE", key, seconds, fields);
    }

    /**
     * Makes single fields disappear after a number of milliseconds.
     *
     * <pre>{@code
     * client.hash().hpexpire("typing:chat-9", 3_000, "ada");
     * }</pre>
     *
     * @param key the hash
     * @param milliseconds how long to keep the fields from now
     * @param fields the field names, at least one
     * @return a list with one number per field: 1 when set, -2 when the field does not exist
     * @throws IllegalArgumentException if no field is given
     */
    public Object hpexpire(String key, long milliseconds, String... fields) {
        return fieldCommand("HPEXPIRE", key, milliseconds, fields);
    }

    /**
     * Returns the moment each field expires.
     *
     * <pre>{@code
     * List<?> unixSeconds = (List<?>) client.hash().hexpireTime("devices:ada", "phone");
     * }</pre>
     *
     * @param key the hash
     * @param fields the field names, at least one
     * @return a list with one number per field: seconds since 1 January 1970 UTC, -1 when the field
     *     never expires, -2 when it does not exist
     * @throws IllegalArgumentException if no field is given
     */
    public Object hexpireTime(String key, String... fields) {
        return fieldCommand("HEXPIRETIME", key, null, fields);
    }

    /**
     * Reads fields and removes them in one step, so only one caller gets them.
     *
     * <pre>{@code
     * Object voucher = client.hash().hgetdel("vouchers:ada", "welcome").get(0);
     * }</pre>
     *
     * @param key the hash
     * @param fields the field names, at least one
     * @return one decoded value per field, in the same order; {@code null} for a field that did not
     *     exist
     * @throws IllegalArgumentException if no field is given
     */
    public List<Object> hgetdel(String key, String... fields) {
        return Resp.list(fieldCommand("HGETDEL", key, null, fields)).stream()
                .map(this::decode)
                .toList();
    }

    /**
     * Reads fields and changes their expiry time in the same step.
     *
     * <p>Keep a token for another minute each time it is used:
     *
     * <pre>{@code
     * List<?> tokens =
     *         (List<?>) client.hash().hgetex("tokens:ada", "EX", 60, "FIELDS", 1, "mobile");
     * }</pre>
     *
     * @param key the hash
     * @param args the new expiry ({@code "EX", seconds}, {@code "PX", milliseconds} or {@code
     *     "PERSIST"}), then {@code "FIELDS"}, the number of fields and their names
     * @return a list with one value per field as {@code byte[]}, <strong>not decoded</strong>;
     *     {@code null} for a field that does not exist
     */
    public Object hgetex(String key, Object... args) {
        return raw("HGETEX", key, args);
    }

    /**
     * Writes fields together with an expiry time.
     *
     * <p><strong>The values do not go through the codec.</strong> Encode them yourself, as below,
     * so that {@link #hget} can read them.
     *
     * <pre>{@code
     * byte[] token = client.codec().encode("token-7f3a");
     * client.hash().hsetex("tokens:ada", "EX", 60, "FIELDS", 1, "mobile", token);
     * }</pre>
     *
     * @param key the hash; created when it does not exist
     * @param args the expiry ({@code "EX", seconds} or {@code "PX", milliseconds}), then {@code
     *     "FIELDS"}, the number of fields, and each name followed by its value
     * @return the server's answer as it is: a number, 1 when the fields were written
     */
    public Object hsetex(String key, Object... args) {
        return raw("HSETEX", key, args);
    }

    private Object fieldCommand(String command, String key, Long duration, String... fields) {
        if (fields.length == 0) {
            throw new IllegalArgumentException(command + " requires at least one field");
        }
        List<Object> args = CommandArgs.args(command, key);
        if (duration != null) {
            args.add(duration);
        }
        args.add("FIELDS");
        args.add(fields.length);
        args.addAll(List.of(fields));
        return client.command(args);
    }

    private Object raw(String command, String key, Object... options) {
        List<Object> args = CommandArgs.args(command, key);
        args.addAll(List.of(options));
        return client.command(args);
    }

    private Object decode(Object value) {
        return value instanceof byte[] bytes ? client.codec().decode(bytes) : value;
    }
}
