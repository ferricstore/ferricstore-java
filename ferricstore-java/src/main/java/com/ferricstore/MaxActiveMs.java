package com.ferricstore;

/**
 * How long a Flow may take from its creation to its end: a number of milliseconds, or no limit.
 *
 * <p>A Flow that takes longer ends as {@code failed} with the reason {@code max_active_ms}. Set it
 * for a type with {@link FlowPolicyOptions.Builder#maxActiveMs(MaxActiveMs)}, or for one Flow with
 * {@link CreateOptions.Builder#maxActiveMs(MaxActiveMs)}.
 *
 * <p>A login code is worthless after ten minutes, but this one Flow has no limit:
 *
 * <pre>{@code
 * client.installPolicy("login-code",
 *         FlowPolicyOptions.builder().maxActiveMs(MaxActiveMs.of(600_000)).build());
 * client.create(CreateOptions.builder("code-for-tests", "login-code")
 *         .maxActiveMs(MaxActiveMs.infinity())
 *         .build());
 * }</pre>
 */
public sealed interface MaxActiveMs permits MaxActiveMs.Finite, MaxActiveMs.Infinity {
    /** The longest limit you can set: 365 days in milliseconds. */
    long MAX_FINITE_MILLISECONDS = 31_536_000_000L;

    /**
     * A limit in milliseconds.
     *
     * <pre>{@code
     * MaxActiveMs tenMinutes = MaxActiveMs.of(600_000);
     * }</pre>
     *
     * @param milliseconds 1 to {@link #MAX_FINITE_MILLISECONDS}
     * @return the limit
     * @throws IllegalArgumentException if the number is out of range
     */
    static MaxActiveMs of(long milliseconds) {
        return new Finite(milliseconds);
    }

    /**
     * No limit. Use it for one Flow of a type whose policy sets a limit.
     *
     * <pre>{@code
     * MaxActiveMs noLimit = MaxActiveMs.infinity();
     * }</pre>
     *
     * @return the value that stands for no limit
     */
    static MaxActiveMs infinity() {
        return Infinity.INSTANCE;
    }

    /**
     * A limit in milliseconds; make it with {@link MaxActiveMs#of(long)}.
     *
     * <pre>{@code
     * MaxActiveMs limit = MaxActiveMs.of(600_000);
     * long ms = limit instanceof MaxActiveMs.Finite finite ? finite.milliseconds() : -1;
     * }</pre>
     *
     * @param milliseconds the limit
     */
    record Finite(long milliseconds) implements MaxActiveMs {
        /**
         * Checks the range.
         *
         * @throws IllegalArgumentException if the number is not between 1 and {@link
         *     MaxActiveMs#MAX_FINITE_MILLISECONDS}
         */
        public Finite {
            if (milliseconds <= 0 || milliseconds > MAX_FINITE_MILLISECONDS) {
                throw new IllegalArgumentException(
                        "flow max_active_ms must be between 1 and "
                                + MAX_FINITE_MILLISECONDS
                                + " or infinity");
            }
        }
    }

    /**
     * Stands for no limit; get it with {@link MaxActiveMs#infinity()}.
     *
     * <pre>{@code
     * boolean unlimited = MaxActiveMs.infinity() instanceof MaxActiveMs.Infinity;
     * }</pre>
     */
    final class Infinity implements MaxActiveMs {
        private static final Infinity INSTANCE = new Infinity();

        private Infinity() {}

        @Override
        public String toString() {
            return "infinity";
        }
    }
}
