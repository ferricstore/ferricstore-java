package com.ferricstore;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Stores bytes unchanged: the default codec, for programs that encode their own data.
 *
 * <p>A {@code byte[]} or {@link ByteBuffer} is stored as it is. Anything else is stored as the
 * UTF-8 text of {@code String.valueOf(value)}. That is right for text and numbers but <strong>loses
 * the structure of a map or an object</strong>: {@code Map.of("id", 7)} becomes the text <code>
 * {id=7}</code>, which nothing can read back. Use {@link JsonCodec} for those.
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
     * Returns bytes as they are, and the UTF-8 text of anything else.
     *
     * <p>A {@code byte[]} is not copied: do not change it until the call that sends it has
     * returned.
     *
     * <pre>{@code
     * byte[] sent = new RawCodec().encode("paid"); // the four bytes of "paid"
     * }</pre>
     *
     * @param value a {@code byte[]}, a {@link ByteBuffer} (its remaining bytes), or a value whose
     *     text form you want to store
     * @return the bytes to store, or {@code null} for {@code null}
     */
    @Override
    public byte[] encode(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        if (value instanceof ByteBuffer buffer) {
            ByteBuffer copy = buffer.slice();
            byte[] bytes = new byte[copy.remaining()];
            copy.get(bytes);
            return bytes;
        }
        return String.valueOf(value).getBytes(StandardCharsets.UTF_8);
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
