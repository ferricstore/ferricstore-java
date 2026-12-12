package com.ferricstore;

/** Wire return-shape layout shared by compact claim, complete-and-claim, and push frames. */
enum NativeCompactClaimLayout {
    JOBS(1, false, false),
    JOBS_STATE(2, true, false),
    JOBS_ATTRIBUTES(3, false, true),
    JOBS_STATE_ATTRIBUTES(4, true, true);

    private final int wireCode;
    private final boolean includesState;
    private final boolean includesAttributes;

    NativeCompactClaimLayout(int wireCode, boolean includesState, boolean includesAttributes) {
        this.wireCode = wireCode;
        this.includesState = includesState;
        this.includesAttributes = includesAttributes;
    }

    int wireCode() {
        return wireCode;
    }

    boolean includesState() {
        return includesState;
    }

    boolean includesAttributes() {
        return includesAttributes;
    }

    static NativeCompactClaimLayout fromOptions(boolean includeState, boolean includeAttributes) {
        if (includeState && includeAttributes) {
            return JOBS_STATE_ATTRIBUTES;
        }
        if (includeState) {
            return JOBS_STATE;
        }
        if (includeAttributes) {
            return JOBS_ATTRIBUTES;
        }
        return JOBS;
    }
}
