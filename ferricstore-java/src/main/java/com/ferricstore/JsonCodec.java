package com.ferricstore;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Stores values as JSON: the right choice for maps, lists, records and your own classes.
 *
 * <p>The SDKs for other languages read and write the same JSON, so a Python program can work on
 * Flows that this program created.
 *
 * <p>Send an order to a worker as a map:
 *
 * <pre>{@code
 * try (FerricStoreClient client =
 *         FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
 *     client.create(
 *             CreateOptions.builder("order-1001", "order")
 *                     .payload(Map.of("customer", "ada", "total", 42))
 *                     .build());
 * }
 * }</pre>
 *
 * <p>The server takes a Flow that comes twice as one only when its bytes are the same. A record
 * always writes its fields in one order. {@code Map.of} with several entries has another order in
 * every process, and then sending the same work again is refused with "flow idempotency conflict".
 * If you send such maps, let Jackson sort them:
 *
 * <pre>{@code
 * ObjectMapper mapper = new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
 * FerricStoreClient client =
 *         FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec(mapper));
 * }</pre>
 */
public final class JsonCodec implements Codec {
    private final ObjectMapper mapper;

    /**
     * Makes a codec with Jackson's default settings.
     *
     * <p>It handles maps, lists, records and plain classes. Dates such as {@code Instant} need a
     * Jackson module: pass your own mapper to {@link #JsonCodec(ObjectMapper)}.
     */
    public JsonCodec() {
        this(new ObjectMapper());
    }

    /**
     * Makes a codec that uses your own Jackson mapper.
     *
     * <p>Use this to share one configuration with the rest of your program: modules for dates,
     * naming rules, or ignoring unknown fields.
     *
     * <pre>{@code
     * ObjectMapper mapper = new ObjectMapper();
     * mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
     * FerricStoreClient client =
     *         FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec(mapper));
     * }</pre>
     *
     * @param mapper the mapper to use; do not change its configuration afterwards
     */
    public JsonCodec(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    /**
     * Writes a value as JSON.
     *
     * <pre>{@code
     * byte[] stored = new JsonCodec().encode(Map.of("total", 42)); // {"total":42}
     * }</pre>
     *
     * @param value a map, a list, a record, or any object Jackson can write
     * @return the JSON text as UTF-8 bytes, or {@code null} for {@code null}
     * @throws FerricStoreException if Jackson cannot write the value, for example a class without
     *     readable properties
     */
    @Override
    public byte[] encode(Object value) {
        if (value == null) {
            return null;
        }
        try {
            return mapper.writeValueAsBytes(value);
        } catch (Exception e) {
            throw new FerricStoreException("failed to encode JSON payload", e);
        }
    }

    /**
     * Reads JSON into maps, lists, strings, numbers and booleans.
     *
     * <pre>{@code
     * Map<?, ?> order = (Map<?, ?>) new JsonCodec().decode(stored);
     * }</pre>
     *
     * @param value JSON text as UTF-8 bytes
     * @return the value, or {@code null} for {@code null}
     * @throws FerricStoreException if the bytes are not JSON; usually another program stored them
     *     with a different codec
     */
    @Override
    public Object decode(byte[] value) {
        if (value == null) {
            return null;
        }
        try {
            return mapper.readValue(value, Object.class);
        } catch (Exception e) {
            throw new FerricStoreException("failed to decode JSON payload", e);
        }
    }

    /**
     * Reads JSON into one of your own classes.
     *
     * <pre>{@code
     * Order order = new JsonCodec().decode(stored, Order.class);
     * }</pre>
     *
     * @param value JSON text as UTF-8 bytes
     * @param type the class to build
     * @param <T> the type you get back
     * @return the object, or {@code null} for {@code null}
     * @throws FerricStoreException if the bytes are not JSON or do not fit the class, for example
     *     because of a field the class does not have
     */
    @Override
    public <T> T decode(byte[] value, Class<T> type) {
        if (value == null) {
            return null;
        }
        try {
            return mapper.readValue(value, type);
        } catch (Exception e) {
            throw new FerricStoreException("failed to decode JSON payload as " + type.getName(), e);
        }
    }
}
