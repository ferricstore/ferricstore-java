package com.ferricstore;

/**
 * Makes your type from the stored result of a step. You need one only for types that a class cannot
 * name, such as {@code List<Order>}; otherwise pass the class.
 *
 * <pre>{@code
 * DurableResultDecoder<Integer> grams =
 *         bytes -> Integer.parseInt(new String(bytes, StandardCharsets.UTF_8));
 * }</pre>
 *
 * @param <T> your type
 */
@FunctionalInterface
public interface DurableResultDecoder<T> {
    /**
     * Makes your type from the bytes.
     *
     * @param encoded what the client's codec made of the result
     * @return the result
     */
    T decode(byte[] encoded);
}
