package com.ferricstore;

/**
 * Reads and writes single bits: millions of yes/no answers in very little memory.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>A bitmap is a normal value whose bits you address by number, for example by customer number.
 * One million customers take 125 KB. A single very high number makes the value large, so use it for
 * numbers that start near 0 and have few gaps.
 *
 * <p>Which customers were active today, and how many:
 *
 * <pre>{@code
 * BitmapStore active = client.bitmap();
 * active.setbit("active:2026-03-01", 1042, 1);
 * boolean wasActive = active.getbit("active:2026-03-01", 1042) == 1;
 * long customers = active.bitcount("active:2026-03-01");
 * }</pre>
 */
public final class BitmapStore {
    private final FerricStoreClient client;

    BitmapStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Sets one bit.
     *
     * <pre>{@code
     * boolean first = client.bitmap().setbit("active:2026-03-01", 1042, 1) == 0;
     * }</pre>
     *
     * @param key the bitmap; created when it does not exist
     * @param offset the number of the bit, counted from 0
     * @param value 1 for yes, 0 for no
     * @return the bit's value before, 0 or 1
     */
    public long setbit(String key, long offset, int value) {
        return Resp.number(client.command("SETBIT", key, offset, value));
    }

    /**
     * Reads one bit.
     *
     * <pre>{@code
     * boolean active = client.bitmap().getbit("active:2026-03-01", 1042) == 1;
     * }</pre>
     *
     * @param key the bitmap
     * @param offset the number of the bit, counted from 0
     * @return 0 or 1; 0 for a bit that was never set or a key that does not exist
     */
    public long getbit(String key, long offset) {
        return Resp.number(client.command("GETBIT", key, offset));
    }

    /**
     * Counts the bits that are 1.
     *
     * <pre>{@code
     * long activeCustomers = client.bitmap().bitcount("active:2026-03-01");
     * }</pre>
     *
     * @param key the bitmap
     * @return the number of bits set to 1, or 0 when the key does not exist
     */
    public long bitcount(String key) {
        return Resp.number(client.command("BITCOUNT", key));
    }

    /**
     * Counts the bits that are 1 in a part of the bitmap.
     *
     * <p>Active customers with a number below 1000:
     *
     * <pre>{@code
     * long active = client.bitmap().bitcount("active:2026-03-01", 0, 999, "BIT");
     * }</pre>
     *
     * @param key the bitmap
     * @param range the first and last position, both included, then {@code "BYTE"} (the default) or
     *     {@code "BIT"} for what they count
     * @return the number of bits set to 1 in that part
     */
    public long bitcount(String key, Object... range) {
        java.util.List<Object> args = CommandArgs.args("BITCOUNT", key);
        args.addAll(java.util.List.of(range));
        return Resp.number(client.command(args));
    }

    /**
     * Finds the first bit with a given value.
     *
     * <p>Find the first free seat:
     *
     * <pre>{@code
     * long seat = client.bitmap().bitpos("seats:concert-9", 0);
     * }</pre>
     *
     * @param key the bitmap
     * @param bit 1 or 0, the value to look for
     * @param range where to look: a start, an end, and {@code "BYTE"} (the default) or {@code
     *     "BIT"} for what they count; nothing for everywhere
     * @return the number of the bit, or -1 when there is none
     */
    public long bitpos(String key, int bit, Object... range) {
        java.util.List<Object> args = CommandArgs.args("BITPOS", key, bit);
        args.addAll(java.util.List.of(range));
        return Resp.number(client.command(args));
    }

    /**
     * Combines bitmaps and stores the result.
     *
     * <p>Customers who were active on both days:
     *
     * <pre>{@code
     * client.bitmap().bitop("AND", "{active}:both", "{active}:saturday", "{active}:sunday");
     * long loyal = client.bitmap().bitcount("{active}:both");
     * }</pre>
     *
     * @param operation {@code AND}, {@code OR}, {@code XOR}, or {@code NOT} with one source
     * @param destination where to store the result; replaced when it exists
     * @param keys the bitmaps to combine, in the hash slot of {@code destination}
     * @return the size of the result in bytes
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public long bitop(String operation, String destination, String... keys) {
        java.util.List<String> all = new java.util.ArrayList<>();
        all.add(destination);
        all.addAll(java.util.List.of(keys));
        HashSlot.requireSame("BITOP", all);
        java.util.List<Object> args = CommandArgs.args("BITOP", operation, destination);
        args.addAll(java.util.List.of(keys));
        return Resp.number(client.command(args));
    }
}
