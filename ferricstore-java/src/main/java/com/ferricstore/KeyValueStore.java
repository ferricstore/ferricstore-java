package com.ferricstore;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Reads and writes single values by key: sessions, cached pages, counters and flags.
 *
 * <p><strong>Needs the FerricStore (Elixir) server; ferricstore2 has only Flows.</strong>
 *
 * <p>Values go through the client's {@link Codec}, and {@code get} gives back what {@code set}
 * stored. Writes are durable: when a call returns, the value survives a restart of the server. A
 * key stays until you delete it or until its expiry time, if it has one. One value can be at most 1
 * MiB unless the server is configured otherwise.
 *
 * <p>Some calls touch several keys at once and need them in one <em>hash slot</em>. Put the same
 * text in braces to get that: <code>{order-1001}:status</code> and <code>{order-1001}:total</code>
 * are always together. {@link #mset}, {@link #msetnx}, {@link #rename}, {@link #renamenx} and
 * {@link #copy} need it.
 *
 * <p>For work that has to be done by a worker, with retries, use a Flow instead: {@link
 * FerricStoreClient#create(CreateOptions)}.
 *
 * <p>Cache a customer profile for ten minutes:
 *
 * <pre>{@code
 * KeyValueStore kv = client.kv();
 * Map<String, String> profile = Map.of("name", "Ada", "plan", "pro");
 * kv.set("profile:ada", profile, SetOptions.builder().exSeconds(600).build());
 * Object cached = kv.get("profile:ada"); // null after ten minutes
 * }</pre>
 */
public final class KeyValueStore {
    private final FerricStoreClient client;

    KeyValueStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Reads the value of a key.
     *
     * <pre>{@code
     * Object session = client.kv().get("session:ada");
     * if (session == null) {
     *     redirectToLogin();
     * }
     * }</pre>
     *
     * @param key the key to read
     * @return the decoded value, or {@code null} when the key does not exist or has expired
     * @throws FerricStoreException if the key holds another kind of data, such as a hash or a list
     *     ({@code WRONGTYPE}), or if the client's codec cannot read what is stored
     */
    public Object get(String key) {
        Object value = client.command("GET", key);
        return value instanceof byte[] bytes ? client.codec().decode(bytes) : value;
    }

    /**
     * Reads the value of a key into the class you name.
     *
     * <pre>{@code
     * Order order = client.kv().get("order:1001", Order.class);
     * }</pre>
     *
     * @param key the key to read
     * @param type what the codec should build; {@link JsonCodec} accepts your own classes, {@link
     *     RawCodec} only {@code byte[]} and {@code String}
     * @param <T> the type you get back
     * @return the value, or {@code null} when the key does not exist or has expired
     * @throws FerricStoreException if the value does not fit that class, or the key holds another
     *     kind of data
     */
    public <T> T get(String key, Class<T> type) {
        Object value = client.command("GET", key);
        return value instanceof byte[] bytes
                ? client.codec().decode(bytes, type)
                : type.cast(value);
    }

    /**
     * Stores a value, replacing whatever the key held.
     *
     * <p>An expiry time the key had is removed. To keep it, to set one, or to write only when the
     * key is new, use {@link #set(String, Object, SetOptions)}.
     *
     * <pre>{@code
     * client.kv().set("feature:new-checkout", true);
     * }</pre>
     *
     * @param key the key to write
     * @param value the value, encoded by the client's codec; must not be {@code null}
     * @return {@code true} once the value is stored
     * @throws IllegalArgumentException if the value is {@code null}; use {@link #del} to remove a
     *     key
     */
    public boolean set(String key, Object value) {
        return Boolean.TRUE.equals(set(key, value, SetOptions.builder().build()));
    }

    /**
     * Stores a value with an expiry time, a condition, or both.
     *
     * <p>Let only the first of several programs send the daily report:
     *
     * <pre>{@code
     * SetOptions firstOnly = SetOptions.builder().nx(true).exSeconds(86_400).build();
     * if (client.kv().set("daily-report:2026-03-01", "sent", firstOnly) != null) {
     *     sendDailyReport();
     * }
     * }</pre>
     *
     * @param key the key to write
     * @param value the value, encoded by the client's codec
     * @param options expiry and conditions; see {@link SetOptions}
     * @return without {@code get}: {@code true} when stored and <strong>{@code null}</strong>, not
     *     {@code false}, when {@code nx} or {@code xx} prevented the write. With {@code get}: the
     *     value the key held before, or {@code null} when there was none
     */
    public Object set(String key, Object value, SetOptions options) {
        List<Object> args = CommandArgs.args("SET", key, client.codec().encode(value));
        CommandArgs.append(args, "EX", options.exSeconds());
        CommandArgs.append(args, "PX", options.pxMilliseconds());
        CommandArgs.append(args, "EXAT", options.exatSeconds());
        CommandArgs.append(args, "PXAT", options.pxatMillis());
        if (options.nx()) {
            args.add("NX");
        }
        if (options.xx()) {
            args.add("XX");
        }
        if (options.get()) {
            args.add("GET");
        }
        if (options.keepTtl()) {
            args.add("KEEPTTL");
        }
        Object response = client.command(args);
        if (!options.get()) {
            return response == null ? null : CommandArgs.ok(response);
        }
        return response instanceof byte[] bytes ? client.codec().decode(bytes) : response;
    }

    /**
     * Removes keys, whatever kind of data they hold.
     *
     * <p>Forget a cached profile after the customer changed it:
     *
     * <pre>{@code
     * client.kv().del("profile:ada");
     * }</pre>
     *
     * @param keys the keys to remove; they may be in different hash slots
     * @return how many of them existed
     */
    public long del(String... keys) {
        List<Object> args = CommandArgs.args("DEL");
        args.addAll(List.of(keys));
        return Resp.number(client.command(args));
    }

    /**
     * Counts how many of the given keys exist.
     *
     * <pre>{@code
     * if (client.kv().exists("maintenance") == 1) {
     *     showMaintenancePage();
     * }
     * }</pre>
     *
     * @param keys the keys to look for; a key named twice is counted twice
     * @return how many exist, from 0 to the number of keys given
     */
    public long exists(String... keys) {
        List<Object> args = CommandArgs.args("EXISTS");
        args.addAll(List.of(keys));
        return Resp.number(client.command(args));
    }

    /**
     * Reads several keys in one round trip.
     *
     * <p>The keys may be in different hash slots. The values are then not read at one single
     * moment.
     *
     * <pre>{@code
     * List<Object> prices = client.kv().mget(List.of("price:apple", "price:pear"));
     * }</pre>
     *
     * @param keys the keys to read
     * @return one decoded value per key, in the same order; {@code null} for a key that does not
     *     exist or that holds a hash, list or other structure
     */
    public List<Object> mget(List<String> keys) {
        List<Object> args = CommandArgs.args("MGET");
        args.addAll(keys);
        return Resp.list(client.command(args)).stream()
                .map(item -> item instanceof byte[] bytes ? client.codec().decode(bytes) : item)
                .toList();
    }

    /**
     * Stores several values at once: either all are written or none.
     *
     * <pre>{@code
     * client.kv().mset(Map.of("{order-1001}:status", "paid", "{order-1001}:total", 42));
     * }</pre>
     *
     * @param entries the values by key; all keys must be in one hash slot, so give them the same
     *     <code>{...}</code> part
     * @return {@code true} once all are stored
     * @throws IllegalArgumentException if the map is empty, a value is {@code null}, or the keys
     *     are in different hash slots; nothing is sent
     */
    public boolean mset(Map<String, ?> entries) {
        List<String> keys = validatedBulkKeys("MSET", entries);
        List<Object> args = CommandArgs.args("MSET");
        for (String key : keys) {
            args.add(key);
            args.add(encoded(entries.get(key), key));
        }
        return CommandArgs.ok(client.command(args));
    }

    /**
     * Stores several values only when none of the keys exists yet.
     *
     * <p>Reserve a user name together with its owner:
     *
     * <pre>{@code
     * boolean mine =
     *         client.kv().msetnx(Map.of("{name:ada}:owner", "user-7", "{name:ada}:since", 2026));
     * }</pre>
     *
     * @param entries the values by key; all keys must be in one hash slot
     * @return {@code true} when all were stored, {@code false} when at least one key existed and
     *     nothing was written
     * @throws IllegalArgumentException if the map is empty, a value is {@code null}, or the keys
     *     are in different hash slots
     */
    public boolean msetnx(Map<String, ?> entries) {
        List<String> keys = validatedBulkKeys("MSETNX", entries);
        List<Object> args = CommandArgs.args("MSETNX");
        for (String key : keys) {
            args.add(key);
            args.add(encoded(entries.get(key), key));
        }
        Object response = client.command(args);
        return Boolean.TRUE.equals(response) || Resp.number(response) == 1;
    }

    /**
     * Adds one to a counter, safely with many programs counting at once.
     *
     * <pre>{@code
     * long visits = client.kv().incr("visits:2026-03-01");
     * }</pre>
     *
     * @param key the counter; a missing one starts at 0
     * @return the new value
     * @throws FerricStoreException if the key holds something that is not a whole number
     */
    public long incr(String key) {
        return Resp.number(client.command("INCR", key));
    }

    /**
     * Takes one off a counter, safely with many programs counting at once.
     *
     * <pre>{@code
     * if (client.kv().decr("seats:concert-9") < 0) {
     *     client.kv().incr("seats:concert-9"); // sold out: put the seat back
     * }
     * }</pre>
     *
     * @param key the counter; a missing one starts at 0, so the first result is -1
     * @return the new value, which may be negative
     * @throws FerricStoreException if the key holds something that is not a whole number
     */
    public long decr(String key) {
        return Resp.number(client.command("DECR", key));
    }

    /**
     * Adds an amount to a counter.
     *
     * <pre>{@code
     * long bytesSent = client.kv().incrBy("traffic:tenant-a", response.length);
     * }</pre>
     *
     * @param key the counter; a missing one starts at 0
     * @param by how much to add; may be negative
     * @return the new value
     * @throws FerricStoreException if the key holds something that is not a whole number
     */
    public long incrBy(String key, long by) {
        return Resp.number(client.command("INCRBY", key, by));
    }

    /**
     * Takes an amount off a counter.
     *
     * <pre>{@code
     * long credits = client.kv().decrBy("credits:tenant-a", 25);
     * }</pre>
     *
     * @param key the counter; a missing one starts at 0
     * @param by how much to take off
     * @return the new value, which may be negative; the server does not stop at 0
     * @throws FerricStoreException if the key holds something that is not a whole number
     */
    public long decrBy(String key, long by) {
        return Resp.number(client.command("DECRBY", key, by));
    }

    /**
     * Adds a decimal amount to a number.
     *
     * <p>Results are rounded like any {@code double}. Count money in cents with {@link #incrBy}
     * instead.
     *
     * <pre>{@code
     * double hours = client.kv().incrByFloat("gpu-hours:tenant-a", 0.25);
     * }</pre>
     *
     * @param key the number; a missing one starts at 0
     * @param by how much to add; may be negative
     * @return the new value
     * @throws FerricStoreException if the key holds something that is not a number
     */
    public double incrByFloat(String key, double by) {
        return Resp.decimal(client.command("INCRBYFLOAT", key, by));
    }

    /**
     * Adds text or bytes to the end of a value.
     *
     * <p>Use it with {@link RawCodec} or {@link StringCodec}. With {@link JsonCodec} every part is
     * encoded on its own ({@code "a""b"}), and {@code get} cannot read the result.
     *
     * <pre>{@code
     * client.kv().append("import-log:2026-03-01", "row 17 skipped\n");
     * }</pre>
     *
     * @param key the key to extend; created when it does not exist
     * @param value what to add, encoded by the client's codec
     * @return the new length in bytes
     */
    public long append(String key, Object value) {
        return Resp.number(client.command("APPEND", key, client.codec().encode(value)));
    }

    /**
     * Returns the size of a stored value in bytes, without reading it.
     *
     * <p>The size is that of the encoded value: the text {@code paid} stored with {@link JsonCodec}
     * is 6 bytes because of the quotes.
     *
     * <pre>{@code
     * if (client.kv().strlen("report:2026-03") > 500_000) {
     *     warnAboutLargeReport();
     * }
     * }</pre>
     *
     * @param key the key to measure
     * @return the size in bytes, or 0 when the key does not exist
     */
    public long strlen(String key) {
        return Resp.number(client.command("STRLEN", key));
    }

    /**
     * Reads a value and removes the key in one step, so only one caller gets it.
     *
     * <p>Accept a one-time login code once:
     *
     * <pre>{@code
     * Object code = client.kv().getdel("login-code:ada");
     * boolean valid = "493021".equals(code);
     * }</pre>
     *
     * @param key the key to read and remove
     * @return the decoded value, or {@code null} when the key did not exist
     */
    public Object getdel(String key) {
        return decode(client.command("GETDEL", key));
    }

    /**
     * Reads a value and changes its expiry time in the same step.
     *
     * <p>Keep a session alive for another half hour each time it is used:
     *
     * <pre>{@code
     * Object session = client.kv().getex("session:ada", "EX", 1800);
     * }</pre>
     *
     * @param key the key to read
     * @param options one of {@code "EX", seconds}, {@code "PX", milliseconds}, {@code "EXAT",
     *     unixSeconds}, {@code "PXAT", unixMilliseconds} or {@code "PERSIST"} (no expiry any more);
     *     nothing leaves the expiry as it is
     * @return the decoded value, or {@code null} when the key does not exist
     */
    public Object getex(String key, Object... options) {
        List<Object> args = CommandArgs.args("GETEX", key);
        args.addAll(List.of(options));
        return decode(client.command(args));
    }

    /**
     * Stores a value only when the key does not exist yet.
     *
     * <p>The key gets no expiry time. To set one in the same step, use {@link #set(String, Object,
     * SetOptions)} with {@code nx} and {@code exSeconds}.
     *
     * <pre>{@code
     * boolean created = client.kv().setnx("username:ada", "user-7");
     * }</pre>
     *
     * @param key the key to create
     * @param value the value, encoded by the client's codec
     * @return {@code true} when stored, {@code false} when the key already existed
     */
    public boolean setnx(String key, Object value) {
        return Resp.number(client.command("SETNX", key, client.codec().encode(value))) == 1;
    }

    /**
     * Stores a value that disappears after a number of seconds.
     *
     * <pre>{@code
     * client.kv().setex("password-reset:ada", 900, "token-7f3a");
     * }</pre>
     *
     * @param key the key to write; an existing value and its expiry are replaced
     * @param seconds how long to keep it; at least 1
     * @param value the value, encoded by the client's codec
     * @return {@code true} once stored
     * @throws FerricStoreException if {@code seconds} is 0 or negative
     */
    public boolean setex(String key, long seconds, Object value) {
        return CommandArgs.ok(client.command("SETEX", key, seconds, client.codec().encode(value)));
    }

    /**
     * Stores a value that disappears after a number of milliseconds.
     *
     * <p>Ignore a second click within half a second:
     *
     * <pre>{@code
     * client.kv().psetex("clicked:ada:buy", 500, 1);
     * }</pre>
     *
     * @param key the key to write; an existing value and its expiry are replaced
     * @param milliseconds how long to keep it; at least 1
     * @param value the value, encoded by the client's codec
     * @return {@code true} once stored
     * @throws FerricStoreException if {@code milliseconds} is 0 or negative
     */
    public boolean psetex(String key, long milliseconds, Object value) {
        return CommandArgs.ok(
                client.command("PSETEX", key, milliseconds, client.codec().encode(value)));
    }

    /**
     * Reads a part of a value, by byte position.
     *
     * <p>The part does not go through the codec, because a slice of an encoded value is rarely
     * valid on its own.
     *
     * <p>Read only the header of a stored file:
     *
     * <pre>{@code
     * byte[] header = (byte[]) client.kv().getrange("upload:42", 0, 15);
     * }</pre>
     *
     * @param key the key to read
     * @param start the first byte, counted from 0; negative counts from the end, -1 being the last
     *     byte
     * @param end the last byte, included
     * @return the bytes as {@code byte[]}
     */
    public Object getrange(String key, long start, long end) {
        return client.command("GETRANGE", key, start, end);
    }

    /**
     * Overwrites a part of a value, starting at a byte position.
     *
     * <p>Use it with {@link RawCodec}: other codecs change the bytes that are written.
     *
     * <pre>{@code
     * client.kv().setrange("record:42", 5, "PAID");
     * }</pre>
     *
     * @param key the key to change; created when it does not exist
     * @param offset where to start writing, counted in bytes from 0; a gap is filled with zero
     *     bytes
     * @param value what to write, encoded by the client's codec
     * @return the length of the whole value afterwards, in bytes
     */
    public long setrange(String key, long offset, Object value) {
        return Resp.number(client.command("SETRANGE", key, offset, client.codec().encode(value)));
    }

    /**
     * Makes a key disappear after a number of seconds.
     *
     * <p>Works for every kind of data, not only plain values.
     *
     * <pre>{@code
     * client.kv().expire("cart:ada", 3600);
     * }</pre>
     *
     * @param key the key
     * @param seconds how long to keep it from now; 0 or less removes it at once
     * @return {@code true} when set, {@code false} when the key does not exist
     */
    public boolean expire(String key, long seconds) {
        return Resp.number(client.command("EXPIRE", key, seconds)) == 1;
    }

    /**
     * Makes a key disappear after a number of seconds, if a condition holds.
     *
     * <p>Extend a session but never shorten it:
     *
     * <pre>{@code
     * client.kv().expire("session:ada", 1800, "GT");
     * }</pre>
     *
     * @param key the key
     * @param seconds how long to keep it from now
     * @param condition {@code NX}: only when it has no expiry; {@code XX}: only when it has one;
     *     {@code GT}: only when the new time is later; {@code LT}: only when it is earlier; {@code
     *     null}: always
     * @return {@code true} when set, {@code false} when the key does not exist or the condition did
     *     not hold
     * @throws IllegalArgumentException for any other condition
     */
    public boolean expire(String key, long seconds, String condition) {
        return expiry("EXPIRE", key, seconds, condition);
    }

    /**
     * Makes a key disappear after a number of milliseconds.
     *
     * <pre>{@code
     * client.kv().pexpire("typing:ada", 1_500);
     * }</pre>
     *
     * @param key the key
     * @param milliseconds how long to keep it from now; 0 or less removes it at once
     * @return {@code true} when set, {@code false} when the key does not exist
     */
    public boolean pexpire(String key, long milliseconds) {
        return expiry("PEXPIRE", key, milliseconds, null);
    }

    /**
     * Makes a key disappear after a number of milliseconds, if a condition holds.
     *
     * <pre>{@code
     * client.kv().pexpire("upload-slot:42", 30_000, "NX");
     * }</pre>
     *
     * @param key the key
     * @param milliseconds how long to keep it from now
     * @param condition {@code NX} (has no expiry), {@code XX} (has one), {@code GT} (new time is
     *     later), {@code LT} (new time is earlier) or {@code null} for always
     * @return {@code true} when set, {@code false} when the key does not exist or the condition did
     *     not hold
     * @throws IllegalArgumentException for any other condition
     */
    public boolean pexpire(String key, long milliseconds, String condition) {
        return expiry("PEXPIRE", key, milliseconds, condition);
    }

    /**
     * Makes a key disappear at a moment in time, given in seconds.
     *
     * <p>Drop today's counter at midnight UTC:
     *
     * <pre>{@code
     * long midnight = LocalDate.now(ZoneOffset.UTC).plusDays(1).toEpochSecond(LocalTime.MIN, ZoneOffset.UTC);
     * client.kv().expireAt("visits:today", midnight);
     * }</pre>
     *
     * @param key the key
     * @param unixSeconds seconds since 1 January 1970 UTC; a moment in the past removes the key at
     *     once
     * @return {@code true} when set, {@code false} when the key does not exist
     */
    public boolean expireAt(String key, long unixSeconds) {
        return expiry("EXPIREAT", key, unixSeconds, null);
    }

    /**
     * Makes a key disappear at a moment in time, if a condition holds.
     *
     * <pre>{@code
     * client.kv().expireAt("coupon:SPRING", couponEnd.getEpochSecond(), "LT");
     * }</pre>
     *
     * @param key the key
     * @param unixSeconds seconds since 1 January 1970 UTC
     * @param condition {@code NX} (has no expiry), {@code XX} (has one), {@code GT} (new time is
     *     later), {@code LT} (new time is earlier) or {@code null} for always
     * @return {@code true} when set, {@code false} when the key does not exist or the condition did
     *     not hold
     * @throws IllegalArgumentException for any other condition
     */
    public boolean expireAt(String key, long unixSeconds, String condition) {
        return expiry("EXPIREAT", key, unixSeconds, condition);
    }

    /**
     * Makes a key disappear at a moment in time, given in milliseconds.
     *
     * <pre>{@code
     * client.kv().pexpireAt("coupon:SPRING", couponEnd.toEpochMilli());
     * }</pre>
     *
     * @param key the key
     * @param unixMilliseconds milliseconds since 1 January 1970 UTC, as {@code
     *     System.currentTimeMillis()} gives
     * @return {@code true} when set, {@code false} when the key does not exist
     */
    public boolean pexpireAt(String key, long unixMilliseconds) {
        return expiry("PEXPIREAT", key, unixMilliseconds, null);
    }

    /**
     * Makes a key disappear at a moment in time in milliseconds, if a condition holds.
     *
     * <pre>{@code
     * client.kv().pexpireAt("coupon:SPRING", couponEnd.toEpochMilli(), "GT");
     * }</pre>
     *
     * @param key the key
     * @param unixMilliseconds milliseconds since 1 January 1970 UTC
     * @param condition {@code NX} (has no expiry), {@code XX} (has one), {@code GT} (new time is
     *     later), {@code LT} (new time is earlier) or {@code null} for always
     * @return {@code true} when set, {@code false} when the key does not exist or the condition did
     *     not hold
     * @throws IllegalArgumentException for any other condition
     */
    public boolean pexpireAt(String key, long unixMilliseconds, String condition) {
        return expiry("PEXPIREAT", key, unixMilliseconds, condition);
    }

    /**
     * Returns how many seconds a key has left.
     *
     * <pre>{@code
     * long seconds = client.kv().ttl("session:ada");
     * if (seconds >= 0 && seconds < 60) {
     *     warnAboutLogout();
     * }
     * }</pre>
     *
     * @param key the key
     * @return the seconds left; -1 when the key never expires; -2 when it does not exist
     */
    public long ttl(String key) {
        return Resp.number(client.command("TTL", key));
    }

    /**
     * Returns how many milliseconds a key has left.
     *
     * <pre>{@code
     * long waitMs = client.kv().pttl("clicked:ada:buy");
     * }</pre>
     *
     * @param key the key
     * @return the milliseconds left; -1 when the key never expires; -2 when it does not exist
     */
    public long pttl(String key) {
        return Resp.number(client.command("PTTL", key));
    }

    /**
     * Removes the expiry time of a key, so it stays until you delete it.
     *
     * <p>A guest cart becomes permanent when the guest signs up:
     *
     * <pre>{@code
     * client.kv().persist("cart:guest-42");
     * }</pre>
     *
     * @param key the key
     * @return {@code true} when an expiry was removed, {@code false} when the key has none or does
     *     not exist
     */
    public boolean persist(String key) {
        return Resp.number(client.command("PERSIST", key)) == 1;
    }

    /**
     * Returns the moment a key expires, in seconds.
     *
     * <pre>{@code
     * Instant until = Instant.ofEpochSecond(client.kv().expireTime("coupon:SPRING"));
     * }</pre>
     *
     * @param key the key
     * @return seconds since 1 January 1970 UTC; -1 when the key never expires; -2 when it does not
     *     exist
     */
    public long expireTime(String key) {
        return Resp.number(client.command("EXPIRETIME", key));
    }

    /**
     * Returns the moment a key expires, in milliseconds.
     *
     * <pre>{@code
     * Instant until = Instant.ofEpochMilli(client.kv().pexpireTime("coupon:SPRING"));
     * }</pre>
     *
     * @param key the key
     * @return milliseconds since 1 January 1970 UTC; -1 when the key never expires; -2 when it does
     *     not exist
     */
    public long pexpireTime(String key) {
        return Resp.number(client.command("PEXPIRETIME", key));
    }

    /**
     * Tells what kind of data a key holds.
     *
     * <p>Useful in a tool that shows any key, to pick the store to read it with.
     *
     * <pre>{@code
     * if (client.kv().type("cart:ada").equals("hash")) {
     *     showCart(client.hash().hgetall("cart:ada"));
     * }
     * }</pre>
     *
     * @param key the key
     * @return {@code string}, {@code hash}, {@code list}, {@code set}, {@code zset}, {@code
     *     stream}, or {@code none} when the key does not exist
     */
    public String type(String key) {
        return Resp.string(client.command("TYPE", key));
    }

    /**
     * Lists all keys that match a pattern, in one answer.
     *
     * <p>Only for small stores and for debugging: the server collects every match before it
     * answers. Use {@link #scan} in a program.
     *
     * <pre>{@code
     * for (Object key : client.kv().keys("session:*")) {
     *     System.out.println(new String((byte[]) key, StandardCharsets.UTF_8));
     * }
     * }</pre>
     *
     * @param pattern {@code *} stands for any text and {@code ?} for one character; a pattern such
     *     as {@code session:*} is the fastest kind
     * @return the keys as {@code byte[]}, in no particular order; empty when nothing matches
     */
    public List<Object> keys(String pattern) {
        return Resp.list(client.command("KEYS", pattern));
    }

    /**
     * Goes through all keys in small steps, without holding up the server.
     *
     * <p>Call it with {@code "0"} first and then with the cursor from each answer, until the cursor
     * is {@code "0"} again. Keys that are added or removed meanwhile may or may not appear.
     *
     * <p>Remove all sessions:
     *
     * <pre>{@code
     * String cursor = "0";
     * do {
     *     List<?> page = (List<?>) client.kv().scan(cursor, "session:*", 100L);
     *     cursor = new String((byte[]) page.get(0), StandardCharsets.UTF_8);
     *     for (Object key : (List<?>) page.get(1)) {
     *         client.kv().del(new String((byte[]) key, StandardCharsets.UTF_8));
     *     }
     * } while (!cursor.equals("0"));
     * }</pre>
     *
     * @param cursor {@code "0"} to start, then the cursor from the last answer
     * @param match a pattern such as {@code session:*}; {@code null} for all keys
     * @param count about how many keys to look at per step; {@code null} for the server's default
     * @return a list of two: the next cursor as {@code byte[]}, and a list of keys as {@code
     *     byte[]} that may be empty before the end
     */
    public Object scan(String cursor, String match, Long count) {
        List<Object> args = new ArrayList<>(List.of("SCAN", cursor));
        CommandArgs.append(args, "MATCH", match);
        CommandArgs.append(args, "COUNT", count);
        return client.command(args);
    }

    /**
     * Removes keys, exactly like {@link #del}.
     *
     * <p>It exists because other key-value servers free the memory later with this command. On
     * FerricStore there is no difference.
     *
     * <pre>{@code
     * client.kv().unlink("report:2024", "report:2025");
     * }</pre>
     *
     * @param keys the keys to remove
     * @return how many of them existed
     */
    public long unlink(String... keys) {
        List<Object> args = CommandArgs.args("UNLINK");
        args.addAll(List.of(keys));
        return Resp.number(client.command(args));
    }

    /**
     * Gives a value another key, replacing what the new key held.
     *
     * <p>Publish a price list that was built under a temporary key:
     *
     * <pre>{@code
     * client.kv().rename("{prices}:next", "{prices}:current");
     * }</pre>
     *
     * @param key the key to rename
     * @param newKey the new key, in the same hash slot
     * @return {@code true} once renamed; the expiry time moves along
     * @throws FerricStoreException if {@code key} does not exist, or the keys are in different hash
     *     slots ({@code CROSSSLOT})
     */
    public boolean rename(String key, String newKey) {
        return CommandArgs.ok(client.command("RENAME", key, newKey));
    }

    /**
     * Gives a value another key, unless the new key is taken.
     *
     * <pre>{@code
     * boolean moved = client.kv().renamenx("{ada}:draft", "{ada}:published");
     * }</pre>
     *
     * @param key the key to rename
     * @param newKey the new key, in the same hash slot
     * @return {@code true} when renamed, {@code false} when {@code newKey} already exists
     * @throws FerricStoreException if {@code key} does not exist, or the keys are in different hash
     *     slots
     */
    public boolean renamenx(String key, String newKey) {
        return Resp.number(client.command("RENAMENX", key, newKey)) == 1;
    }

    /**
     * Copies a value to another key.
     *
     * <p>Keep yesterday's settings before changing them:
     *
     * <pre>{@code
     * client.kv().copy("{settings}:live", "{settings}:backup", "REPLACE");
     * }</pre>
     *
     * @param source the key to copy
     * @param destination the new key, in the same hash slot
     * @param options {@code "REPLACE"} to overwrite an existing destination; nothing leaves it
     *     alone
     * @return {@code true} when copied, {@code false} when the source does not exist or the
     *     destination does and {@code "REPLACE"} was not given
     * @throws FerricStoreException if the keys are in different hash slots
     */
    public boolean copy(String source, String destination, Object... options) {
        List<Object> args = CommandArgs.args("COPY", source, destination);
        args.addAll(List.of(options));
        return Resp.number(client.command(args)) == 1;
    }

    /**
     * Returns one key picked at random, for looking around in a store.
     *
     * <pre>{@code
     * String key = client.kv().randomKey();
     * System.out.println(key + " holds a " + client.kv().type(key));
     * }</pre>
     *
     * @return a key, or {@code null} when the store is empty
     */
    public String randomKey() {
        return Resp.optionalString(client.command("RANDOMKEY"));
    }

    /**
     * Asks how the server holds a value, for debugging memory use.
     *
     * <p>Find out how long a cached page has not been read:
     *
     * <pre>{@code
     * Object idleSeconds = client.kv().object("IDLETIME", "page:/pricing");
     * }</pre>
     *
     * @param subcommand {@code IDLETIME} (seconds since the last use), {@code FREQ} (how often it
     *     is used), {@code ENCODING}, {@code REFCOUNT} or {@code HELP}
     * @param args the key; nothing for {@code HELP}
     * @return the server's answer as it is, or {@code null} when the key does not exist
     */
    public Object object(String subcommand, Object... args) {
        List<Object> command = CommandArgs.args("OBJECT", subcommand);
        command.addAll(List.of(args));
        return client.command(command);
    }

    private boolean expiry(String command, String key, long value, String condition) {
        List<Object> args = CommandArgs.args(command, key, value);
        if (condition != null) {
            String normalized = condition.toUpperCase(java.util.Locale.ROOT);
            if (!List.of("NX", "XX", "GT", "LT").contains(normalized)) {
                throw new IllegalArgumentException("expiry condition must be NX, XX, GT, or LT");
            }
            args.add(normalized);
        }
        return Resp.number(client.command(args)) == 1;
    }

    private Object decode(Object value) {
        return value instanceof byte[] bytes ? client.codec().decode(bytes) : value;
    }

    private List<String> validatedBulkKeys(String command, Map<String, ?> entries) {
        if (entries == null || entries.isEmpty()) {
            throw new IllegalArgumentException(command + " requires at least one key/value pair");
        }
        List<String> keys = new ArrayList<>(entries.keySet());
        keys.sort(Comparator.naturalOrder());
        HashSlot.requireSame(command, keys);
        return keys;
    }

    private byte[] encoded(Object value, String key) {
        byte[] encoded = client.codec().encode(value);
        if (encoded == null) {
            throw new IllegalArgumentException("value for key " + key + " must not encode to null");
        }
        return encoded;
    }
}
