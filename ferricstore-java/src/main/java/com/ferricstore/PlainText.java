package com.ferricstore;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalAmount;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;

/** The bytes of a value for the codecs that do not turn everything into JSON. */
final class PlainText {
    private static final ObjectMapper JSON = mapper();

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

    private static ObjectMapper mapper() {
        ObjectMapper mapper =
                JsonCodec.stableMapper()
                        .findAndRegisterModules()
                        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        Set<Object> registered = mapper.getRegisteredModuleIds();
        SimpleModule fallback = new SimpleModule("ferricstore-plaintext-jdk");
        boolean added = false;
        if (!hasModule(registered, "jsr310", "JavaTimeModule")) {
            fallback.addSerializer(TemporalAccessor.class, ToStringSerializer.instance);
            fallback.addSerializer(TemporalAmount.class, ToStringSerializer.instance);
            fallback.addSerializer(ZoneId.class, ToStringSerializer.instance);
            added = true;
        }
        if (!hasModule(registered, "jdk8", "Jdk8Module")) {
            fallback.addSerializer(Optional.class, new OptionalSerializer());
            fallback.addSerializer(OptionalInt.class, new OptionalIntSerializer());
            fallback.addSerializer(OptionalLong.class, new OptionalLongSerializer());
            fallback.addSerializer(OptionalDouble.class, new OptionalDoubleSerializer());
            added = true;
        }
        if (added) {
            mapper.registerModule(fallback);
        }
        return mapper;
    }

    private static boolean hasModule(Set<Object> registered, String token, String className) {
        for (Object id : registered) {
            String text = String.valueOf(id);
            if (text.contains(token) || text.contains(className)) {
                return true;
            }
        }
        return false;
    }

    private static byte[] json(Object value) {
        try {
            return JsonCodec.write(JSON, value);
        } catch (JsonProcessingException error) {
            throw new FerricStoreException("failed to write the value as JSON text", error);
        }
    }

    @SuppressWarnings("rawtypes")
    private static final class OptionalSerializer extends JsonSerializer<Optional> {
        @Override
        public void serialize(Optional value, JsonGenerator gen, SerializerProvider serializers)
                throws IOException {
            if (value.isPresent()) {
                serializers.defaultSerializeValue(value.get(), gen);
            } else {
                gen.writeNull();
            }
        }
    }

    private static final class OptionalIntSerializer extends JsonSerializer<OptionalInt> {
        @Override
        public void serialize(OptionalInt value, JsonGenerator gen, SerializerProvider serializers)
                throws IOException {
            if (value.isPresent()) {
                gen.writeNumber(value.getAsInt());
            } else {
                gen.writeNull();
            }
        }
    }

    private static final class OptionalLongSerializer extends JsonSerializer<OptionalLong> {
        @Override
        public void serialize(OptionalLong value, JsonGenerator gen, SerializerProvider serializers)
                throws IOException {
            if (value.isPresent()) {
                gen.writeNumber(value.getAsLong());
            } else {
                gen.writeNull();
            }
        }
    }

    private static final class OptionalDoubleSerializer extends JsonSerializer<OptionalDouble> {
        @Override
        public void serialize(
                OptionalDouble value, JsonGenerator gen, SerializerProvider serializers)
                throws IOException {
            if (value.isPresent()) {
                gen.writeNumber(value.getAsDouble());
            } else {
                gen.writeNull();
            }
        }
    }
}
