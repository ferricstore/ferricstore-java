package com.ferricstore;

import java.util.List;
import java.util.Map;

/**
 * Encodes compact native Flow request payloads ({@code 0x91}, {@code 0x9D}, {@code 0x9F}, {@code
 * 0xA1}-{@code 0xA3}).
 */
final class NativeCompactFlowRequestCodec {
    static final int TAG_CLAIM_DUE = 0x91;
    static final int TAG_COMPLETE_MANY = 0x92;
    static final int TAG_COMPLETE_MANY_OK = 0x93;
    static final int TAG_VALUE_MGET = 0x9D;
    static final int TAG_COMPLETE_AND_CLAIM = 0x9F;
    static final int TAG_PUSH_SUBSCRIBE = 0xA1;
    static final int TAG_PUSH_CREDIT = 0xA2;
    static final int TAG_PUSH_UNSUBSCRIBE = 0xA3;

    /** Set in the partition mode of a claim that ends with its preferred partitions. */
    static final int CLAIM_PREFERENCE = 0x80;

    /** Set in the partition mode of a claim that ends with its preferred states (ADR-066). */
    static final int CLAIM_STATE_PREFERENCE = 0x40;

    static final long DEFAULT_RECLAIM_RATIO = 25L;

    private NativeCompactFlowRequestCodec() {}

    static byte[] tryEncodeValueMget(Map<String, Object> payload) {
        if (payload == null) {
            return null;
        }
        for (String key : payload.keySet()) {
            if (!"refs".equals(key) && !"max_bytes".equals(key)) {
                return null;
            }
        }
        Object rawRefs = payload.get("refs");
        if (!(rawRefs instanceof List<?> refs) || refs.isEmpty()) {
            return null;
        }
        long maxBytes = Long.MIN_VALUE;
        if (payload.containsKey("max_bytes")) {
            Object rawMax = payload.get("max_bytes");
            if (!(rawMax instanceof Byte
                    || rawMax instanceof Short
                    || rawMax instanceof Integer
                    || rawMax instanceof Long)) {
                return null;
            }
            maxBytes = ((Number) rawMax).longValue();
            if (maxBytes < 0) {
                return null;
            }
        }
        long size = 1L + Long.BYTES + Integer.BYTES;
        Object[] encodedRefs = new Object[refs.size()];
        for (int index = 0; index < refs.size(); index++) {
            Object ref = binaryValue(refs.get(index));
            if (ref == null) {
                return null;
            }
            encodedRefs[index] = ref;
            size = add(size, binarySize(ref));
        }
        byte[] out = allocate(size);
        int offset = 0;
        out[offset++] = (byte) TAG_VALUE_MGET;
        offset = writeLong(out, offset, maxBytes);
        offset = writeInt(out, offset, encodedRefs.length);
        for (Object ref : encodedRefs) {
            offset = writeBinary(out, offset, ref);
        }
        return out;
    }

    static boolean isCompactClaimEligible(ClaimDueOptions options) {
        if (options == null
                || !options.jobOnly()
                || options.nowMs() != 0
                || !options.states().isEmpty()
                || options.payloadMaxBytes() != null
                || !options.values().isEmpty()
                || options.valueMaxBytes() != null
                || options.forkGroup() != null
                || options.forkArm() != null) {
            return false;
        }
        if (Boolean.TRUE.equals(options.payload())) {
            return false;
        }
        return options.type() != null
                && !options.type().isEmpty()
                && options.worker() != null
                && !options.worker().isEmpty();
    }

    static byte[] encodeClaimDue(ClaimDueOptions options, long leaseMs, int limit) {
        if (options.state() != null && !options.states().isEmpty()) {
            throw new IllegalArgumentException("state and states are mutually exclusive");
        }
        if (options.partitionKey() != null && !options.partitionKeys().isEmpty()) {
            throw new IllegalArgumentException(
                    "partitionKey and partitionKeys are mutually exclusive");
        }
        if (leaseMs <= 0) {
            throw new IllegalArgumentException("leaseMs must be positive");
        }
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        long blockMs = options.blockMs() == null ? -1L : options.blockMs();
        if (options.blockMs() != null && blockMs < 0) {
            throw new IllegalArgumentException("blockMs must be non-negative");
        }
        boolean reclaimExpired = options.reclaimExpired() == null || options.reclaimExpired();
        long reclaimRatio =
                options.reclaimRatio() == null ? DEFAULT_RECLAIM_RATIO : options.reclaimRatio();
        long priority = options.priority() == null ? Long.MIN_VALUE : options.priority();
        NativeCompactClaimLayout layout =
                NativeCompactClaimLayout.fromOptions(
                        options.includeState(), options.includeAttributes());

        Object typeVal = requireBinary(options.type());
        Object stateVal = options.state() == null ? null : requireBinary(options.state());
        Object workerVal = requireBinary(options.worker());

        long size =
                1L
                        + binarySize(typeVal)
                        + optionalBinarySize(stateVal)
                        + binarySize(workerVal)
                        + Long.BYTES * 3L
                        + 1L
                        + Long.BYTES * 2L
                        + 1L;

        byte[] out = allocate(add(size, partitionsSize(options)));
        int offset = 0;
        out[offset++] = (byte) TAG_CLAIM_DUE;
        offset = writeBinary(out, offset, typeVal);
        offset = writeOptionalBinary(out, offset, stateVal);
        offset = writeBinary(out, offset, workerVal);
        offset = writeLong(out, offset, leaseMs);
        offset = writeLong(out, offset, limit);
        offset = writeLong(out, offset, blockMs);
        out[offset++] = (byte) (reclaimExpired ? 1 : 0);
        offset = writeLong(out, offset, reclaimRatio);
        offset = writeLong(out, offset, priority);
        out[offset++] = (byte) layout.wireCode();
        writePartitions(out, offset, options);
        return out;
    }

    /**
     * Bytes of a claim's partition mode, the partitions it takes from, and any preferred partitions
     * or states.
     */
    private static long partitionsSize(ClaimDueOptions options) {
        long size = 1L;
        if (options.partitionKey() != null) {
            size = add(size, binarySize(requireBinary(options.partitionKey())));
        } else if (!options.partitionKeys().isEmpty()) {
            size = add(size, listSize(options.partitionKeys()));
        }
        boolean hasPrefPartitions = !options.preferPartitions().isEmpty();
        boolean hasPrefStates = !options.preferStates().isEmpty();
        if (hasPrefPartitions || hasPrefStates) {
            size = add(size, Long.BYTES);
            if (hasPrefPartitions) {
                size = add(size, listSize(options.preferPartitions()));
            }
            if (hasPrefStates) {
                size = add(size, listSize(options.preferStates()));
            }
        }
        return size;
    }

    private static void writePartitions(byte[] out, int start, ClaimDueOptions options) {
        List<String> preferredPartitions = options.preferPartitions();
        List<String> preferredStates = options.preferStates();
        int preference =
                (preferredPartitions.isEmpty() ? 0 : CLAIM_PREFERENCE)
                        | (preferredStates.isEmpty() ? 0 : CLAIM_STATE_PREFERENCE);
        int offset = start + 1;
        if (options.partitionKey() != null) {
            out[start] = (byte) (preference | 1);
            offset = writeBinary(out, offset, options.partitionKey());
        } else if (!options.partitionKeys().isEmpty()) {
            out[start] = (byte) (preference | 2);
            offset = writeList(out, offset, options.partitionKeys());
        } else {
            out[start] = (byte) preference;
        }
        if (preference != 0) {
            Long windowMs = options.preferWindowMs();
            offset = writeLong(out, offset, windowMs == null ? -1L : windowMs);
            if (!preferredPartitions.isEmpty()) {
                offset = writeList(out, offset, preferredPartitions);
            }
            if (!preferredStates.isEmpty()) {
                writeList(out, offset, preferredStates);
            }
        }
    }

    private static long listSize(List<String> values) {
        long size = Integer.BYTES;
        for (String value : values) {
            size = add(size, binarySize(requireBinary(value)));
        }
        return size;
    }

    private static int writeList(byte[] out, int start, List<String> values) {
        int offset = writeInt(out, start, values.size());
        for (String value : values) {
            offset = writeBinary(out, offset, value);
        }
        return offset;
    }

    static byte[] encodeCompleteManyCompact(CompleteManyOptions options, long effectiveNowMs) {
        Object partition =
                options == null || options.partitionKey() == null
                        ? null
                        : requireBinary(options.partitionKey());
        List<ClaimedItem> items = options == null ? List.of() : options.items();
        int marker =
                options == null || options.returnOkOnSuccess()
                        ? TAG_COMPLETE_MANY_OK
                        : TAG_COMPLETE_MANY;
        byte independentByte;
        if (options == null || options.independent() == null) {
            independentByte = 0;
        } else {
            independentByte = (byte) (options.independent() ? 2 : 1);
        }

        long size = 1L + optionalBinarySize(partition) + Long.BYTES + 1L + Integer.BYTES;
        Object[][] encodedItems = new Object[items.size()][3];
        long[] fences = new long[items.size()];
        for (int index = 0; index < items.size(); index++) {
            ClaimedItem item = items.get(index);
            Object id = requireBinary(item.id());
            Object itemPartition =
                    partition == null && item.partitionKey() != null
                            ? requireBinary(item.partitionKey())
                            : null;
            Object lease = requireBinary(item.leaseToken());
            encodedItems[index][0] = id;
            encodedItems[index][1] = itemPartition;
            encodedItems[index][2] = lease;
            fences[index] = item.fencingToken();
            size = add(size, binarySize(id));
            size = add(size, optionalBinarySize(itemPartition));
            size = add(size, binarySize(lease));
            size = add(size, Long.BYTES);
        }

        byte[] out = allocate(size);
        int offset = 0;
        out[offset++] = (byte) marker;
        offset = writeOptionalBinary(out, offset, partition);
        offset = writeLong(out, offset, effectiveNowMs);
        out[offset++] = independentByte;
        offset = writeInt(out, offset, items.size());
        for (int index = 0; index < items.size(); index++) {
            offset = writeBinary(out, offset, encodedItems[index][0]);
            offset = writeOptionalBinary(out, offset, encodedItems[index][1]);
            offset = writeBinary(out, offset, encodedItems[index][2]);
            offset = writeLong(out, offset, fences[index]);
        }
        return out;
    }

    static byte[] encodeCompleteAndClaim(byte[] completeBody, byte[] claimBody) {
        long size = add(add(1L, completeBody.length), claimBody.length);
        byte[] out = allocate(size);
        out[0] = (byte) TAG_COMPLETE_AND_CLAIM;
        System.arraycopy(completeBody, 0, out, 1, completeBody.length);
        System.arraycopy(claimBody, 0, out, 1 + completeBody.length, claimBody.length);
        return out;
    }

    static byte[] encodePushSubscribe(
            long subscriptionId, int initialCredits, int maxBatch, byte[] claimBody) {
        long size = add(1L + Long.BYTES + Integer.BYTES * 2L, claimBody.length);
        byte[] out = allocate(size);
        int offset = 0;
        out[offset++] = (byte) TAG_PUSH_SUBSCRIBE;
        offset = writeLong(out, offset, subscriptionId);
        offset = writeInt(out, offset, initialCredits);
        offset = writeInt(out, offset, maxBatch);
        System.arraycopy(claimBody, 0, out, offset, claimBody.length);
        return out;
    }

    static byte[] encodePushCredit(long subscriptionId, int grantCredits) {
        byte[] out = new byte[1 + Long.BYTES + Integer.BYTES];
        int offset = 0;
        out[offset++] = (byte) TAG_PUSH_CREDIT;
        offset = writeLong(out, offset, subscriptionId);
        writeInt(out, offset, grantCredits);
        return out;
    }

    static byte[] encodePushUnsubscribe(long subscriptionId) {
        byte[] out = new byte[1 + Long.BYTES];
        out[0] = (byte) TAG_PUSH_UNSUBSCRIBE;
        writeLong(out, 1, subscriptionId);
        return out;
    }

    private static Object requireBinary(String text) {
        if (text == null) {
            throw new IllegalArgumentException("compact Flow string field cannot be null");
        }
        binaryLength(text);
        return text;
    }

    private static Object binaryValue(Object value) {
        if (value instanceof byte[]) {
            return value;
        }
        if (!(value instanceof String text)) {
            return null;
        }
        binaryLength(text);
        return text;
    }

    private static int binaryLength(Object value) {
        return NativeFlowManyCodec.binaryLength(value);
    }

    private static long binarySize(Object value) {
        return NativeFlowManyCodec.binarySize(value);
    }

    private static long optionalBinarySize(Object value) {
        return NativeFlowManyCodec.optionalBinarySize(value);
    }

    private static long add(long current, long bytes) {
        return NativeFlowManyCodec.add(current, bytes);
    }

    private static byte[] allocate(long size) {
        return NativeFlowManyCodec.allocate(size);
    }

    private static int writeBinary(byte[] target, int offset, Object value) {
        return NativeFlowManyCodec.writeBinary(target, offset, value);
    }

    private static int writeOptionalBinary(byte[] target, int offset, Object value) {
        return NativeFlowManyCodec.writeOptionalBinary(target, offset, value);
    }

    private static int writeInt(byte[] target, int offset, int value) {
        return NativeFlowManyCodec.writeInt(target, offset, value);
    }

    private static int writeLong(byte[] target, int offset, long value) {
        return NativeFlowManyCodec.writeLong(target, offset, value);
    }
}
