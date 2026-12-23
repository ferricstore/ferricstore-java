package com.ferricstore;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** FerricStore 0.8 capabilities negotiated from the server's HELLO response. */
public record NegotiatedCapabilities(
        int maxResponseBytes,
        Map<Integer, String> compactResponseCodecs,
        boolean authRequired,
        /** Whether claims can prefer partitions ({@code ferricstore2} 0.2.12+). */
        boolean claimPreference) {
    public NegotiatedCapabilities {
        if (maxResponseBytes <= 0) {
            throw new IllegalArgumentException("maxResponseBytes must be positive");
        }
        compactResponseCodecs =
                Collections.unmodifiableMap(new LinkedHashMap<>(compactResponseCodecs));
    }

    /** Capabilities of a server whose claims cannot prefer partitions. */
    public NegotiatedCapabilities(
            int maxResponseBytes,
            Map<Integer, String> compactResponseCodecs,
            boolean authRequired) {
        this(maxResponseBytes, compactResponseCodecs, authRequired, false);
    }

    /** Returns whether the server declared {@code codec} for {@code opcode} in HELLO. */
    public boolean supportsCompactCodec(int opcode, String codec) {
        return codec != null && codec.equals(compactResponseCodecs.get(opcode));
    }
}
