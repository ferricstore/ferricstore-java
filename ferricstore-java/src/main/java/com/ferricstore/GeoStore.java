package com.ferricstore;

import java.util.List;

/**
 * Stores places by longitude and latitude and finds the ones near a point.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>Place names go through the client's {@link Codec} when you add them, but {@link #geosearch},
 * {@link #geopos} and {@link #geohash} return undecoded {@code byte[]}. The places are kept in a
 * sorted set, so {@code client.zset().zrem(key, name)} removes one.
 *
 * <p>Find the nearest couriers for a pickup:
 *
 * <pre>{@code
 * GeoStore geo = client.geo();
 * geo.geoadd("couriers", List.of(
 *         new GeoMember(13.40, 52.52, "courier-7"), new GeoMember(13.45, 52.51, "courier-9")));
 * List<?> nearest = (List<?>) geo.geosearch("couriers",
 *         "FROMLONLAT", 13.41, 52.52, "BYRADIUS", 5, "km", "ASC", "COUNT", 3);
 * String first = (String) client.codec().decode((byte[]) nearest.get(0));
 * }</pre>
 */
public final class GeoStore {
    private final FerricStoreClient client;

    GeoStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Adds places, or moves the ones that are already there.
     *
     * <pre>{@code
     * client.geo().geoadd("couriers", List.of(new GeoMember(13.40, 52.52, "courier-7")));
     * }</pre>
     *
     * @param key the collection of places; created when it does not exist
     * @param members the places, at least one
     * @return how many are new; a moved place does not count
     * @throws IllegalArgumentException if {@code members} is empty
     * @throws FerricStoreException if a longitude or latitude is out of range
     */
    public long geoadd(String key, List<GeoMember> members) {
        return geoadd(key, members, GeoAddOptions.builder().build());
    }

    /**
     * Adds or moves places under a condition.
     *
     * <p>Move a courier only if they are still on duty:
     *
     * <pre>{@code
     * client.geo().geoadd("couriers", List.of(new GeoMember(13.41, 52.53, "courier-7")),
     *         GeoAddOptions.builder().xx(true).ch(true).build());
     * }</pre>
     *
     * @param key the collection of places; created when it does not exist
     * @param members the places, at least one
     * @param options the conditions; see {@link GeoAddOptions}
     * @return how many are new, or new and moved with {@code ch}
     * @throws IllegalArgumentException if {@code members} is empty
     * @throws FerricStoreException if a longitude or latitude is out of range
     */
    public long geoadd(String key, List<GeoMember> members, GeoAddOptions options) {
        if (members == null || members.isEmpty()) {
            throw new IllegalArgumentException("GEOADD requires at least one member");
        }
        java.util.Objects.requireNonNull(options, "GEOADD options");
        List<Object> args = CommandArgs.args("GEOADD", key);
        if (options.nx()) {
            args.add("NX");
        }
        if (options.xx()) {
            args.add("XX");
        }
        if (options.ch()) {
            args.add("CH");
        }
        for (GeoMember member : members) {
            args.add(member.longitude());
            args.add(member.latitude());
            args.add(client.codec().encode(member.member()));
        }
        return Resp.number(client.command(args));
    }

    /**
     * Reads the coordinates of places.
     *
     * <pre>{@code
     * List<?> found = (List<?>) client.geo().geopos("couriers", "courier-7");
     * List<?> position = (List<?>) found.get(0);
     * double longitude = Double.parseDouble(new String((byte[]) position.get(0), StandardCharsets.UTF_8));
     * }</pre>
     *
     * @param key the collection of places
     * @param members the names of the places
     * @return a list with one entry per name: a list of longitude and latitude as {@code byte[]}
     *     text, or {@code null} for an unknown place. The numbers differ from what you stored by
     *     less than a millimetre
     */
    public Object geopos(String key, Object... members) {
        List<Object> args = CommandArgs.args("GEOPOS", key);
        for (Object member : members) {
            args.add(client.codec().encode(member));
        }
        return client.command(args);
    }

    /**
     * Returns the distance between two places, in a straight line.
     *
     * <pre>{@code
     * String km = client.geo().geodist("couriers", "courier-7", "courier-9", "km");
     * }</pre>
     *
     * @param key the collection of places
     * @param member1 the name of the first place
     * @param member2 the name of the second place
     * @param unit {@code m}, {@code km}, {@code mi} or {@code ft}; {@code null} for metres
     * @return the distance as text, such as {@code "3.5617"}, or {@code null} when one of the
     *     places is unknown
     */
    public String geodist(String key, Object member1, Object member2, String unit) {
        List<Object> args =
                CommandArgs.args(
                        "GEODIST",
                        key,
                        client.codec().encode(member1),
                        client.codec().encode(member2));
        if (unit != null) {
            args.add(unit);
        }
        Object response = client.command(args);
        return response == null ? null : Resp.string(response);
    }

    /**
     * Returns the standard geohash text of places, which many map services understand.
     *
     * <pre>{@code
     * byte[] hash = (byte[]) client.geo().geohash("shops", "berlin-1").get(0);
     * }</pre>
     *
     * @param key the collection of places
     * @param members the names of the places
     * @return one 11-character text per name as {@code byte[]}; {@code null} for an unknown place
     */
    public List<Object> geohash(String key, Object... members) {
        List<Object> args = CommandArgs.args("GEOHASH", key);
        for (Object member : members) {
            args.add(client.codec().encode(member));
        }
        return Resp.list(client.command(args));
    }

    /**
     * Finds the places in a circle or a rectangle.
     *
     * <p>Shops within 10 km of a customer, nearest first:
     *
     * <pre>{@code
     * List<?> shops = (List<?>) client.geo().geosearch("shops",
     *         "FROMLONLAT", 13.40, 52.52, "BYRADIUS", 10, "km", "ASC");
     * }</pre>
     *
     * @param key the collection of places
     * @param options where to look: {@code "FROMLONLAT", longitude, latitude} or {@code
     *     "FROMMEMBER", name}, then {@code "BYRADIUS", radius, unit} or {@code "BYBOX", width,
     *     height, unit}. Optional: {@code "ASC"} or {@code "DESC"} by distance, {@code "COUNT", n},
     *     {@code "WITHDIST"}, {@code "WITHCOORD"}, {@code "WITHHASH"}. A name after {@code
     *     FROMMEMBER} is not encoded for you: pass {@code client.codec().encode(name)}
     * @return a list of names as {@code byte[]}. With {@code WITHDIST} or {@code WITHCOORD}, each
     *     entry is a list of the name followed by the distance and the coordinates
     */
    public Object geosearch(String key, Object... options) {
        List<Object> args = CommandArgs.args("GEOSEARCH", key);
        args.addAll(List.of(options));
        return client.command(args);
    }

    /**
     * Finds places like {@link #geosearch} and stores them as a new collection.
     *
     * <pre>{@code
     * long nearby = client.geo().geosearchstore("{shops}:near-ada", "{shops}:all",
     *         "FROMLONLAT", 13.40, 52.52, "BYRADIUS", 10, "km");
     * }</pre>
     *
     * @param destination where to store the places; replaced when it exists
     * @param source the collection to search, in the same hash slot
     * @param options the same as for {@link #geosearch}, without the {@code WITH...} ones; {@code
     *     "STOREDIST"} stores the distance as the score
     * @return how many places were stored
     * @throws IllegalArgumentException if the keys are in different hash slots
     */
    public long geosearchstore(String destination, String source, Object... options) {
        HashSlot.requireSame("GEOSEARCHSTORE", List.of(destination, source));
        List<Object> args = CommandArgs.args("GEOSEARCHSTORE", destination, source);
        args.addAll(List.of(options));
        return Resp.number(client.command(args));
    }
}
