package com.ferricstore;

import java.util.Map;

/**
 * One Flow of a {@link FerricStoreClient#createMany(CreateManyOptions)} request.
 *
 * <pre>{@code
 * List<CreateItem> parcels = List.of(
 *         new CreateItem("parcel-1", Map.of("weight", 3), "customer-7"),
 *         new CreateItem("parcel-2", Map.of("weight", 1), "customer-9"));
 * client.createMany(CreateManyOptions.builder("ship-parcel", parcels).build());
 * }</pre>
 *
 * @param id the Flow's name, up to 256 bytes
 * @param payload the input of the work, encoded by the client's codec
 * @param partitionKey the partition of this Flow; {@code null} for the partition of the request, or
 *     one the server chooses
 * @param values named values of this Flow alone
 * @param valueRefs named values of this Flow alone, by reference
 * @param maxActiveMs give up on this Flow after a time; {@code null} for the limit of the request
 */
public record CreateItem(
        String id,
        Object payload,
        String partitionKey,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        MaxActiveMs maxActiveMs) {
    /** Copies the maps, so a later change to yours has no effect. */
    public CreateItem {
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
    }

    /**
     * A Flow with nothing but its payload.
     *
     * <pre>{@code
     * new CreateItem("reminder-ada", Map.of("to", "ada@example.com"));
     * }</pre>
     *
     * @param id the Flow's name, up to 256 bytes
     * @param payload the input of the work, encoded by the client's codec
     */
    public CreateItem(String id, Object payload) {
        this(id, payload, null, Map.of(), Map.of(), null);
    }

    /**
     * A Flow in a partition of its own choice.
     *
     * <pre>{@code
     * new CreateItem("parcel-1", Map.of("weight", 3), "customer-7");
     * }</pre>
     *
     * @param id the Flow's name, up to 256 bytes
     * @param payload the input of the work, encoded by the client's codec
     * @param partitionKey the partition; if one item has one, all items need one
     */
    public CreateItem(String id, Object payload, String partitionKey) {
        this(id, payload, partitionKey, Map.of(), Map.of(), null);
    }

    /**
     * A Flow with named values beside its payload.
     *
     * <pre>{@code
     * new CreateItem("invoice-1", "total 40", null, Map.of("currency", "EUR"), Map.of());
     * }</pre>
     *
     * @param id the Flow's name, up to 256 bytes
     * @param payload the input of the work, encoded by the client's codec
     * @param partitionKey the partition; {@code null} for none of its own
     * @param values named values of this Flow
     * @param valueRefs named values of this Flow, by reference
     */
    public CreateItem(
            String id,
            Object payload,
            String partitionKey,
            Map<String, ?> values,
            Map<String, String> valueRefs) {
        this(id, payload, partitionKey, values, valueRefs, null);
    }
}
