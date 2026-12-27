package com.ferricstore;

import java.nio.charset.StandardCharsets;

/**
 * Stores bytes unchanged: the default codec, for programs that encode their own data.
 *
 * <p>A {@code byte[]} or {@link java.nio.ByteBuffer} is stored as it is. A map, a list, an array or
 * a record is stored as JSON text (with sorted map keys, classpath Jackson modules, {@code
 * java.time} ISO-8601 strings and unwrapped {@link java.util.Optional} / primitive optionals), and
 * anything else as the UTF-8 text of {@code String.valueOf(value)}. Non-serializable objects inside
 * a map, list, array or record throw a {@link FerricStoreException} rather than falling back to
 * {@code toString()}. You always get bytes back; {@link JsonCodec} also gives maps and lists back.
 *
 * <p>Keep images as they are:
 *
 * <pre>{@code
 * try (FerricStoreClient client =
 *         FerricStoreClient.connect("ferric://127.0.0.1:6388", new RawCodec())) {
 *     client.kv().set("thumbnail:42", Files.readAllBytes(Path.of("cat.png")));
 *     byte[] png = client.kv().get("thumbnail:42", byte[].class);
 * }
 * }</pre>
 */
public final class RawCodec implements Codec {
    /** Makes a codec; it has no settings, so one can be shared by the whole program. */
    @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
    public RawCodec() {}

    /**
     * Returns bytes as they are, JSON text for maps, lists, arrays and records, and the UTF-8 text
     * of anything else.
     *
     * <p>A {@code byte[]} is not copied: do not change it until the call that sends it has
     * returned.
     *
     * <pre>{@code
     * byte[] sent = new RawCodec().encode("paid"); // the four bytes of "paid"
     * }</pre>
     *
     * @param value a {@code byte[]}, a {@link java.nio.ByteBuffer} (its remaining bytes), a map,
     *     list, array or record (stored as JSON text, supporting {@code java.time} ISO-8601 values
     *     and {@link java.util.Optional} / primitive optionals), or a value whose text form you
     *     want to store
     * @return the bytes to store, or {@code null} for {@code null}
     * @throws FerricStoreException if a map, list, array or record contains an object that Jackson
     *     cannot serialize as JSON (rather than falling back to {@code toString()})
     */
    @Override
    public byte[] encode(Object value) {
        return value == null ? null : PlainText.encode(value);
    }

    /**
     * Returns the stored bytes without looking at them.
     *
     * <pre>{@code
     * byte[] png = (byte[]) new RawCodec().decode(stored);
     * }</pre>
     *
     * @param value the stored bytes
     * @return the same array, or {@code null}
     */
    @Override
    public Object decode(byte[] value) {
        return value;
    }

    /**
     * Returns the stored bytes, or their UTF-8 text when you ask for a {@code String}.
     *
     * <pre>{@code
     * String status = new RawCodec().decode(stored, String.class); // "paid"
     * }</pre>
     *
     * @param value the stored bytes
     * @param type {@code byte[].class}, {@code Object.class} or {@code String.class}
     * @param <T> the type you get back
     * @return the bytes or the text, or {@code null} for {@code null}
     * @throws FerricStoreException for any other type; use {@link JsonCodec} for your own classes
     */
    @Override
    public <T> T decode(byte[] value, Class<T> type) {
        if (value == null) {
            return null;
        }
        if (type == byte[].class || type == Object.class) {
            return type.cast(value);
        }
        if (type == String.class) {
            return type.cast(new String(value, StandardCharsets.UTF_8));
        }
        throw new FerricStoreException("RawCodec cannot decode " + type.getName());
    }
}
