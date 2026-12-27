package com.ferricstore;

import java.nio.charset.StandardCharsets;

/**
 * Stores text as UTF-8 and always gives text back.
 *
 * <p>Choose it when every value is short text, such as a status, a token or an ID. A number comes
 * back as text ({@code "42"}), and a map as its JSON text. Use {@link JsonCodec} for structured
 * data.
 *
 * <p>Maps, lists, arrays and records are written as JSON text with sorted map keys. Any Jackson
 * modules on the classpath are registered automatically, and {@code java.time} values (as ISO-8601
 * JSON strings) and {@link java.util.Optional} / primitive optionals (unwrapped, or {@code null}
 * when empty) work even without extra modules. An object that Jackson cannot serialize fails with a
 * {@link FerricStoreException} rather than falling back to {@code toString()}.
 *
 * <p>Session tokens:
 *
 * <pre>{@code
 * try (FerricStoreClient client =
 *         FerricStoreClient.connect("ferric://127.0.0.1:6388", new StringCodec())) {
 *     client.kv().setex("session:ada", 3600, "token-7f3a");
 *     String token = (String) client.kv().get("session:ada");
 * }
 * }</pre>
 */
public final class StringCodec implements Codec {
    /** Makes a codec; it has no settings, so one can be shared by the whole program. */
    @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
    public StringCodec() {}

    /**
     * Returns the UTF-8 bytes of the value's text form.
     *
     * <pre>{@code
     * byte[] sent = new StringCodec().encode(42); // the text "42"
     * }</pre>
     *
     * @param value the value to store. A {@code byte[]} or {@link java.nio.ByteBuffer} is stored as
     *     it is; a map, a list, an array or a record as JSON text (supporting {@code java.time}
     *     ISO-8601 values and {@link java.util.Optional} / primitive optionals); and anything else
     *     as {@code String.valueOf} writes it
     * @return the bytes to store, or {@code null} for {@code null}
     * @throws FerricStoreException if a map, list, array or record contains an object that Jackson
     *     cannot serialize as JSON (rather than falling back to {@code toString()})
     */
    @Override
    public byte[] encode(Object value) {
        return value == null ? null : PlainText.encode(value);
    }

    /**
     * Returns the stored bytes as text.
     *
     * <pre>{@code
     * String token = (String) new StringCodec().decode(stored);
     * }</pre>
     *
     * @param value the stored UTF-8 bytes
     * @return a {@code String}, or {@code null} for {@code null}
     */
    @Override
    public Object decode(byte[] value) {
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }

    /**
     * Returns the stored bytes as text; the only useful type is {@code String}.
     *
     * <pre>{@code
     * String token = new StringCodec().decode(stored, String.class);
     * }</pre>
     *
     * @param value the stored UTF-8 bytes
     * @param type {@code String.class}, or a supertype such as {@code Object.class}
     * @param <T> the type you get back
     * @return the text, or {@code null} for {@code null}
     * @throws ClassCastException for any other type, such as {@code Integer.class}: parse the text
     *     yourself, or use {@link JsonCodec}
     */
    @Override
    public <T> T decode(byte[] value, Class<T> type) {
        Object decoded = decode(value);
        return decoded == null ? null : type.cast(decoded);
    }
}
