package com.ferricstore;

/**
 * How {@link KeyValueStore#set(String, Object, SetOptions)} stores a value: when it expires and
 * under which condition it is written.
 *
 * <p>Give at most one of the four expiry times, and at most one of {@code nx} and {@code xx}.
 * Without options the value is always written and never expires.
 *
 * <p>A lock file for a nightly job that frees itself after an hour:
 *
 * <pre>{@code
 * SetOptions options = SetOptions.builder().nx(true).exSeconds(3600).build();
 * boolean started = client.kv().set("nightly-job", "host-3", options) != null;
 * }</pre>
 *
 * @param exSeconds expire after this many seconds; {@code null} for no expiry
 * @param pxMilliseconds expire after this many milliseconds; {@code null} for no expiry
 * @param exatSeconds expire at this moment, in seconds since 1970 UTC; {@code null} for no expiry
 * @param pxatMillis expire at this moment, in milliseconds since 1970 UTC; {@code null} for no
 *     expiry
 * @param nx write only when the key does not exist yet
 * @param xx write only when the key already exists
 * @param get answer with the value the key held before instead of {@code true}
 * @param keepTtl keep the expiry time the key already has; without it, every write removes it
 */
public record SetOptions(
        Long exSeconds,
        Long pxMilliseconds,
        Long exatSeconds,
        Long pxatMillis,
        boolean nx,
        boolean xx,
        boolean get,
        boolean keepTtl) {
    /**
     * Checks that the options fit together.
     *
     * @throws IllegalArgumentException if both {@code nx} and {@code xx} are set, if more than one
     *     expiry is given, if {@code keepTtl} is combined with an expiry, or if an expiry is not
     *     positive
     */
    public SetOptions {
        if (nx && xx) {
            throw new IllegalArgumentException("SET NX and XX options are mutually exclusive");
        }
        int expiryModes =
                present(exSeconds)
                        + present(pxMilliseconds)
                        + present(exatSeconds)
                        + present(pxatMillis);
        if (expiryModes > 1) {
            throw new IllegalArgumentException("SET accepts only one expiration option");
        }
        if (keepTtl && expiryModes != 0) {
            throw new IllegalArgumentException(
                    "SET KEEPTTL and expiration options are mutually exclusive");
        }
        requirePositive(exSeconds, "EX");
        requirePositive(pxMilliseconds, "PX");
        requirePositive(exatSeconds, "EXAT");
        requirePositive(pxatMillis, "PXAT");
    }

    /**
     * Starts a set of options where nothing is set.
     *
     * <pre>{@code
     * SetOptions tenMinutes = SetOptions.builder().exSeconds(600).build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Collects the options for one {@code set}; call only what you need.
     *
     * <pre>{@code
     * SetOptions refreshOnly = SetOptions.builder().xx(true).pxMilliseconds(30_000).build();
     * }</pre>
     */
    public static final class Builder {
        private Long exSeconds;
        private Long pxMilliseconds;
        private Long exatSeconds;
        private Long pxatMillis;
        private boolean nx;
        private boolean xx;
        private boolean get;
        private boolean keepTtl;

        /** Starts with nothing set. */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Builder() {}

        /**
         * Makes the value expire after a number of seconds.
         *
         * @param value seconds from now, at least 1
         * @return this builder
         */
        public Builder exSeconds(long value) {
            exSeconds = value;
            return this;
        }

        /**
         * Makes the value expire after a number of milliseconds.
         *
         * @param value milliseconds from now, at least 1
         * @return this builder
         */
        public Builder pxMilliseconds(long value) {
            pxMilliseconds = value;
            return this;
        }

        /**
         * Makes the value expire at a fixed moment, given in seconds.
         *
         * @param value seconds since 1 January 1970 UTC
         * @return this builder
         */
        public Builder exatSeconds(long value) {
            exatSeconds = value;
            return this;
        }

        /**
         * Makes the value expire at a fixed moment, given in milliseconds.
         *
         * @param value milliseconds since 1 January 1970 UTC
         * @return this builder
         */
        public Builder pxatMillis(long value) {
            pxatMillis = value;
            return this;
        }

        /**
         * Writes only when the key does not exist, so the first writer wins.
         *
         * @param value {@code true} to turn the condition on; off by default
         * @return this builder
         */
        public Builder nx(boolean value) {
            nx = value;
            return this;
        }

        /**
         * Writes only when the key already exists, so a deleted entry is not brought back.
         *
         * @param value {@code true} to turn the condition on; off by default
         * @return this builder
         */
        public Builder xx(boolean value) {
            xx = value;
            return this;
        }

        /**
         * Makes {@code set} return the value the key held before.
         *
         * <p>You then cannot tell from the answer whether {@code nx} or {@code xx} prevented the
         * write when there was no earlier value: both give {@code null}.
         *
         * @param value {@code true} to get the earlier value; off by default
         * @return this builder
         */
        public Builder get(boolean value) {
            get = value;
            return this;
        }

        /**
         * Keeps the expiry time the key already has.
         *
         * @param value {@code true} to keep it; by default a write removes it
         * @return this builder
         */
        public Builder keepTtl(boolean value) {
            keepTtl = value;
            return this;
        }

        /**
         * Finishes the options.
         *
         * @return the options to pass to {@link KeyValueStore#set(String, Object, SetOptions)}
         * @throws IllegalArgumentException if two of them exclude each other; see {@link
         *     SetOptions}
         */
        public SetOptions build() {
            return new SetOptions(
                    exSeconds, pxMilliseconds, exatSeconds, pxatMillis, nx, xx, get, keepTtl);
        }
    }

    private static int present(Long value) {
        return value == null ? 0 : 1;
    }

    private static void requirePositive(Long value, String name) {
        if (value != null && value <= 0) {
            throw new IllegalArgumentException("SET " + name + " must be positive");
        }
    }
}
