package com.ferricstore;

import javax.net.ssl.SSLContext;

/**
 * Settings of a client that speaks the native protocol ({@code ferric://} and {@code ferrics://}):
 * TLS certificates and how many commands may wait for an answer.
 *
 * <p>Trust the certificate authority of your own company:
 *
 * <pre>{@code
 * SSLContext trust = SSLContext.getDefault();
 * NativeTransportOptions options =
 *         NativeTransportOptions.builder().sslContext(trust).build();
 * FerricStoreClient orders = FerricStoreClient.connect(
 *         "ferrics://flows.example.com:6388", new JsonCodec(), options);
 * }</pre>
 *
 * @see FerricStoreClient#connect(String, Codec, NativeTransportOptions)
 */
public final class NativeTransportOptions {
    static final int DEFAULT_MAX_PENDING_REQUESTS = 1_024;

    private final SSLContext sslContext;
    private final int maxPendingRequests;

    private NativeTransportOptions(Builder builder) {
        sslContext = builder.sslContext;
        maxPendingRequests = builder.maxPendingRequests;
    }

    /**
     * The settings a client uses when you give none: the certificates of the Java runtime and 1,024
     * waiting commands.
     *
     * <pre>{@code
     * FerricStoreClient local = FerricStoreClient.connect(
     *         "ferric://127.0.0.1:6388", new JsonCodec(), NativeTransportOptions.defaults());
     * }</pre>
     *
     * @return the default settings
     */
    public static NativeTransportOptions defaults() {
        return builder().build();
    }

    /**
     * Starts a set of options; everything you do not set keeps its default.
     *
     * <pre>{@code
     * NativeTransportOptions options =
     *         NativeTransportOptions.builder().maxPendingRequests(4_096).build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    SSLContext sslContext() {
        return sslContext;
    }

    int maxPendingRequests() {
        return maxPendingRequests;
    }

    /**
     * Collects the settings for {@link NativeTransportOptions}. Every method returns the builder,
     * so calls can be chained.
     *
     * <p>A program that sends many commands without waiting for each answer:
     *
     * <pre>{@code
     * NativeTransportOptions options =
     *         NativeTransportOptions.builder().maxPendingRequests(4_096).build();
     * }</pre>
     */
    public static final class Builder {
        private SSLContext sslContext;
        private int maxPendingRequests = DEFAULT_MAX_PENDING_REQUESTS;

        private Builder() {}

        /**
         * The certificates to use for {@code ferrics://}: your own certificate authority, or a
         * client certificate. Without this the certificates of the Java runtime are used.
         *
         * @param value the TLS settings, or {@code null} for those of the Java runtime; {@code
         *     ferric://} does not use them
         * @return this builder
         */
        public Builder sslContext(SSLContext value) {
            sslContext = value;
            return this;
        }

        /**
         * How many commands may wait for an answer on the connection at the same time. The default
         * is 1,024.
         *
         * <p>One more fails at once with a {@link NativeProtocolException}; nothing was sent then,
         * so you can try again later. Raise it when your program sends many commands with the
         * {@code Async} methods.
         *
         * @param value a positive number of commands
         * @return this builder
         * @throws IllegalArgumentException if the number is not positive
         */
        public Builder maxPendingRequests(int value) {
            if (value <= 0) {
                throw new IllegalArgumentException("maxPendingRequests must be positive");
            }
            maxPendingRequests = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#connect(String, Codec,
         *     NativeTransportOptions)}
         */
        public NativeTransportOptions build() {
            return new NativeTransportOptions(this);
        }
    }
}
