package com.ferricstore;

/**
 * One place for {@link GeoStore#geoadd(String, java.util.List)}. Longitude comes first.
 *
 * <pre>{@code
 * GeoMember berlin = new GeoMember(13.40, 52.52, "berlin-1");
 * client.geo().geoadd("shops", List.of(berlin));
 * }</pre>
 *
 * @param longitude east-west position in degrees, from -180 to 180
 * @param latitude north-south position in degrees, from about -85 to 85
 * @param member the name of the place, encoded by the client's codec
 */
public record GeoMember(double longitude, double latitude, Object member) {}
