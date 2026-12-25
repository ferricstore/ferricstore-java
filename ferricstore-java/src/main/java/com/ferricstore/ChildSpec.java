package com.ferricstore;

import java.util.Map;

/**
 * One child that a Flow starts, such as one parcel of an order. See {@link
 * FerricStoreClient#spawnChildren(SpawnChildrenOptions)}.
 *
 * <p>One parcel for each warehouse:
 *
 * <pre>{@code
 * List<ChildSpec> parcels = List.of(
 *         new ChildSpec("order-1001-rome", "pack-parcel", Map.of("items", List.of("lamp"))),
 *         new ChildSpec("order-1001-oslo", "pack-parcel", Map.of("items", List.of("chair", "rug"))));
 * }</pre>
 *
 * @param id the child's name; build it from the parent's id, so a second try makes the same
 *     children
 * @param type the kind of work; workers claim the child by it
 * @param payload the input of the child, encoded by the client's codec
 * @param partitionKey the child's partition; {@code null} for the parent's, which is the right
 *     choice nearly always. A partition that is kept elsewhere is refused with {@code CROSSSLOT}
 * @param values named values for this child only
 * @param valueRefs named values that are stored already, by name
 * @param maxActiveMs how long this child may take in all; {@code null} for what the group or the
 *     type says
 */
public record ChildSpec(
        String id,
        String type,
        Object payload,
        String partitionKey,
        Map<String, ?> values,
        Map<String, String> valueRefs,
        MaxActiveMs maxActiveMs) {
    /** Copies the maps, so a later change to yours has no effect. */
    public ChildSpec {
        values = ImmutableCopies.map(values);
        valueRefs = ImmutableCopies.map(valueRefs);
    }

    /**
     * A child with an id, a type and a payload.
     *
     * <pre>{@code
     * new ChildSpec("order-1001-rome", "pack-parcel", Map.of("items", List.of("lamp")));
     * }</pre>
     *
     * @param id the child's name
     * @param type the kind of work
     * @param payload the input of the child
     */
    public ChildSpec(String id, String type, Object payload) {
        this(id, type, payload, null, Map.of(), Map.of(), null);
    }

    /**
     * A child in a partition you name.
     *
     * <pre>{@code
     * new ChildSpec("order-1001-rome", "pack-parcel", Map.of("items", 1), "customer-7");
     * }</pre>
     *
     * @param id the child's name
     * @param type the kind of work
     * @param payload the input of the child
     * @param partitionKey the child's partition; when one child names a partition, all children of
     *     the call must
     */
    public ChildSpec(String id, String type, Object payload, String partitionKey) {
        this(id, type, payload, partitionKey, Map.of(), Map.of(), null);
    }

    /**
     * A child with named values beside its payload.
     *
     * <pre>{@code
     * new ChildSpec("chapter-3", "translate-chapter", "It was a dark night.", null,
     *         Map.of("glossary", Map.of("night", "notte")), Map.of());
     * }</pre>
     *
     * @param id the child's name
     * @param type the kind of work
     * @param payload the input of the child
     * @param partitionKey the child's partition; {@code null} for the parent's
     * @param values named values for this child only
     * @param valueRefs named values that are stored already, by name
     */
    public ChildSpec(
            String id,
            String type,
            Object payload,
            String partitionKey,
            Map<String, ?> values,
            Map<String, String> valueRefs) {
        this(id, type, payload, partitionKey, values, valueRefs, null);
    }
}
