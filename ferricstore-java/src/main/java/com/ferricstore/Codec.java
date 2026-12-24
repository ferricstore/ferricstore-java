package com.ferricstore;

/**
 * Turns your values into the bytes the server stores, and back.
 *
 * <p>A client has one codec, chosen at {@link FerricStoreClient#connect(String, Codec) connect}. It
 * is used for Flow payloads, results, errors and named values, and for the values of the key-value
 * stores. Keys, Flow IDs, states and attributes never go through it.
 *
 * <p>Ready-made codecs: {@link JsonCodec} for maps, lists and your own classes, {@link StringCodec}
 * for text, {@link RawCodec} (the default) for bytes. Write your own when all programs that share
 * the data agree on another format, such as Protobuf. Every program that reads a value must use a
 * codec that understands what the writer stored.
 *
 * <p>A codec is called from several threads at the same time, so it must be thread-safe.
 *
 * <p>Compress large JSON values before they are stored:
 *
 * <pre>{@code
 * public final class GzipJsonCodec implements Codec {
 *     private final JsonCodec json = new JsonCodec();
 *
 *     @Override
 *     public byte[] encode(Object value) {
 *         return value == null ? null : gzip(json.encode(value));
 *     }
 *
 *     @Override
 *     public Object decode(byte[] value) {
 *         return value == null ? null : json.decode(gunzip(value));
 *     }
 *
 *     @Override
 *     public <T> T decode(byte[] value, Class<T> type) {
 *         return value == null ? null : json.decode(gunzip(value), type);
 *     }
 * }
 * }</pre>
 */
public interface Codec {
    /**
     * Turns one value into the bytes to store.
     *
     * <pre>{@code
     * byte[] stored = new JsonCodec().encode(Map.of("order_id", "order-1001", "total", 42));
     * }</pre>
     *
     * @param value the value your program passed in; may be {@code null}
     * @return the bytes to store, or {@code null} for a {@code null} value
     * @throws FerricStoreException if the ready-made codecs cannot represent the value
     */
    byte[] encode(Object value);

    /**
     * Turns stored bytes back into a value, with the type the codec picks.
     *
     * <p>{@link JsonCodec} gives maps, lists, strings, numbers and booleans, {@link StringCodec}
     * gives text and {@link RawCodec} gives the bytes unchanged. Use {@link #decode(byte[], Class)}
     * to get one of your own classes.
     *
     * <pre>{@code
     * Object order = new JsonCodec().decode(stored); // {order_id=order-1001, total=42}
     * }</pre>
     *
     * @param value the stored bytes; {@code null} when nothing was stored
     * @return the value, or {@code null} for {@code null} bytes
     * @throws FerricStoreException if the bytes are not in this codec's format, for example text
     *     that another program wrote with a different codec
     */
    Object decode(byte[] value);

    /**
     * Turns stored bytes back into a value of the class you name.
     *
     * <pre>{@code
     * Order order = new JsonCodec().decode(stored, Order.class);
     * }</pre>
     *
     * @param value the stored bytes; {@code null} when nothing was stored
     * @param type the class to build, such as your {@code Order} record
     * @param <T> the type you get back
     * @return the value, or {@code null} for {@code null} bytes
     * @throws FerricStoreException if the bytes do not fit that class
     */
    <T> T decode(byte[] value, Class<T> type);
}
