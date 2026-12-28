package com.ferricstore;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;

/**
 * Stores whole JSON documents by key, whatever codec the client uses.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>It is a small helper for a client whose codec is not {@link JsonCodec}: a document is written
 * and read as a whole, as a normal value. <strong>Only the path {@code "$"}, the whole document, is
 * supported.</strong> To change one field without rewriting the rest, use {@link HashStore}.
 *
 * <pre>{@code
 * client.json().set("order:1001", "$", Map.of("order_id", "order-1001", "total", 42));
 * Order order = client.json().get("order:1001", Order.class);
 * }</pre>
 */
public final class JsonStore {
    private final FerricStoreClient client;
    private final ObjectMapper mapper = new ObjectMapper();

    JsonStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Stores a document as JSON, replacing what the key held.
     *
     * <pre>{@code
     * client.json().set("settings:ada", "$", Map.of("theme", "dark"));
     * }</pre>
     *
     * @param key the key to write
     * @param path {@code "$"}, the whole document
     * @param value a map, a list, a record, or any object Jackson can write
     * @return {@code true} once stored
     * @throws IllegalArgumentException for any other path
     * @throws FerricStoreException if the value cannot be written as JSON
     */
    public boolean set(String key, String path, Object value) {
        requireRoot(path);
        return CommandArgs.ok(client.command("SET", key, write(value)));
    }

    /**
     * Reads a document into the class you name.
     *
     * <pre>{@code
     * Map<?, ?> settings = client.json().get("settings:ada", Map.class);
     * }</pre>
     *
     * @param key the key to read
     * @param type the class to build, such as {@code Map.class} or your own record
     * @param <T> the type you get back
     * @return the document, or {@code null} when the key does not exist
     * @throws FerricStoreException if the value is not JSON or does not fit the class
     */
    public <T> T get(String key, Class<T> type) {
        Object response = client.command("GET", key);
        if (response == null) {
            return null;
        }
        try {
            return mapper.readValue(Resp.string(response), type);
        } catch (Exception e) {
            throw new FerricStoreException("failed to decode JSON.GET response", e);
        }
    }

    /**
     * Removes a document.
     *
     * <pre>{@code
     * client.json().del("settings:ada", "$");
     * }</pre>
     *
     * @param key the key to remove
     * @param path {@code "$"}, the whole document
     * @return 1 when it existed, otherwise 0
     * @throws IllegalArgumentException for any other path
     */
    public long del(String key, String path) {
        requireRoot(path);
        return Resp.number(client.command("DEL", key));
    }

    /**
     * Reads several documents in one round trip, <strong>as JSON text in {@code byte[]}</strong>.
     *
     * <pre>{@code
     * ObjectMapper mapper = new ObjectMapper();
     * for (Object json : client.json().mget(List.of("order:1001", "order:1002"), "$")) {
     *     Order order = json == null ? null : mapper.readValue((byte[]) json, Order.class);
     * }
     * }</pre>
     *
     * @param keys the keys to read
     * @param path {@code "$"}, the whole document
     * @return one entry per key, in the same order; {@code null} for a key that does not exist
     * @throws IllegalArgumentException for any other path
     */
    public List<Object> mget(List<String> keys, String path) {
        requireRoot(path);
        List<Object> args = CommandArgs.args("MGET");
        args.addAll(keys);
        return Resp.list(client.command(args));
    }

    private String write(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (Exception e) {
            throw new FerricStoreException("failed to encode JSON command value", e);
        }
    }

    private static void requireRoot(String path) {
        if (!"$".equals(path)) {
            throw new IllegalArgumentException(
                    "FerricStore JSON documents support the root '$' path only");
        }
    }
}
