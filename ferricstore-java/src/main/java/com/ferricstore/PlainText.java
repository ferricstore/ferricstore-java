package com.ferricstore;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** The bytes of a value for the codecs that do not turn everything into JSON. */
final class PlainText {
    private static final ObjectMapper JSON = JsonCodec.stableMapper();

    private PlainText() {}

    static byte[] encode(Object value) {
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        if (value instanceof ByteBuffer buffer) {
            byte[] bytes = new byte[buffer.remaining()];
            buffer.slice().get(bytes);
            return bytes;
        }
        return hasParts(value)
                ? json(value)
                : String.valueOf(value).getBytes(StandardCharsets.UTF_8);
    }

    // The text form of these is for people, and nothing can read it back.
    private static boolean hasParts(Object value) {
        return value instanceof Map<?, ?>
                || value instanceof Iterable<?>
                        && !(value instanceof java.nio.file.Path) // iterates over its names
                || value instanceof Record
                || value.getClass().isArray();
    }

    private static byte[] json(Object value) {
        try {
            return JsonCodec.write(JSON, value);
        } catch (JsonProcessingException error) {
            throw new FerricStoreException("failed to write the value as JSON text", error);
        }
    }
}
