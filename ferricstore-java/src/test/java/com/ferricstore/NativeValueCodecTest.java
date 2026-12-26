package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class NativeValueCodecTest {
    /**
     * FerricStore 0.12.26 answers governance refusals like this; the first code is the real one,
     * while normal OK frames and standalone maps still reject duplicate keys.
     */
    @Test
    void keepsTheFirstOfARepeatedMapKeyOnlyInErrorResponses() {
        byte[] duplicateMap = duplicateKeyMap();

        assertThrows(NativeProtocolException.class, () -> NativeValueCodec.decode(duplicateMap));
        assertThrows(
                NativeProtocolException.class,
                () ->
                        NativeResponseCodec.decode(
                                responseBody(NativeProtocol.STATUS_OK, duplicateMap)));

        NativeResponseCodec.Response refusal =
                NativeResponseCodec.decode(responseBody(NativeProtocol.STATUS_ERROR, duplicateMap));
        assertEquals(NativeProtocol.STATUS_ERROR, refusal.status());
        assertEquals(Map.of("code", 7L), refusal.value());
    }

    private static byte[] duplicateKeyMap() {
        byte[] twice = NativeValueCodec.encode(Map.of("code", 7L), 64);
        byte[] entry = java.util.Arrays.copyOfRange(twice, 5, twice.length);
        byte[] other = NativeValueCodec.encode(Map.of("code", 1L), 64);
        java.nio.ByteBuffer body = java.nio.ByteBuffer.allocate(5 + 2 * entry.length);
        body.put((byte) 6).putInt(2).put(entry).put(other, 5, entry.length);
        return body.array();
    }

    private static byte[] responseBody(int status, byte[] value) {
        java.nio.ByteBuffer body = java.nio.ByteBuffer.allocate(2 + value.length);
        body.putShort((short) status).put(value);
        return body.array();
    }

    @Test
    void encodesProtocolV1TypedValuesExactly() {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("nil", null);
        value.put("flags", List.of(true, false));
        value.put("number", -2L);
        value.put("ratio", 1.5d);
        value.put("bytes", new byte[] {0x41, 0x42});

        byte[] encoded = NativeValueCodec.encode(value, 1_024);

        assertArrayEquals(
                new byte[] {
                    6,
                    0,
                    0,
                    0,
                    5,
                    0,
                    0,
                    0,
                    3,
                    'n',
                    'i',
                    'l',
                    0,
                    0,
                    0,
                    0,
                    5,
                    'f',
                    'l',
                    'a',
                    'g',
                    's',
                    5,
                    0,
                    0,
                    0,
                    2,
                    1,
                    2,
                    0,
                    0,
                    0,
                    6,
                    'n',
                    'u',
                    'm',
                    'b',
                    'e',
                    'r',
                    3,
                    -1,
                    -1,
                    -1,
                    -1,
                    -1,
                    -1,
                    -1,
                    -2,
                    0,
                    0,
                    0,
                    5,
                    'r',
                    'a',
                    't',
                    'i',
                    'o',
                    7,
                    0x3f,
                    (byte) 0xf8,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    5,
                    'b',
                    'y',
                    't',
                    'e',
                    's',
                    4,
                    0,
                    0,
                    0,
                    2,
                    0x41,
                    0x42
                },
                encoded);

        @SuppressWarnings("unchecked")
        Map<String, Object> decoded = (Map<String, Object>) NativeValueCodec.decode(encoded);
        assertEquals(null, decoded.get("nil"));
        assertEquals(List.of(true, false), decoded.get("flags"));
        assertEquals(-2L, decoded.get("number"));
        assertEquals(1.5d, decoded.get("ratio"));
        assertArrayEquals(new byte[] {0x41, 0x42}, (byte[]) decoded.get("bytes"));
    }

    @Test
    void rejectsOversizedAndMalformedValuesBeforeUnboundedAllocation() {
        assertThrows(
                NativeProtocolException.class,
                () -> NativeValueCodec.encode(Map.of("value", "too large"), 8));
        assertThrows(
                NativeProtocolException.class,
                () -> NativeValueCodec.decode(new byte[] {4, 0, 0, 1, 0}));
        assertThrows(
                NativeProtocolException.class,
                () ->
                        NativeValueCodec.decode(
                                new byte[] {6, 0, 0, 0, 1, 0, 0, 0, 2, (byte) 0xc3, 0x28, 0}));
        assertThrows(
                NativeProtocolException.class,
                () ->
                        NativeValueCodec.decode(
                                new byte[] {
                                    6, 0, 0, 0, 2, 0, 0, 0, 1, 'x', 0, 0, 0, 0, 1, 'x', 0
                                }));
    }
}
