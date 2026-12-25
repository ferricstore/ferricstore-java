package com.ferricstore;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.net.ssl.SSLContext;

/**
 * Settings of a client that reaches the server over HTTP or HTTPS: sign-in, timeouts, size limits
 * and TLS.
 *
 * <p>Use HTTP when only ordinary web traffic gets through, for example behind a gateway or from a
 * function that lives for one request. Otherwise prefer the native protocol ({@code ferric://}): it
 * needs less time per command, and transactions, Pub/Sub and push subscriptions work only there.
 *
 * <p>A client behind a gateway that asks for a token, with a short timeout:
 *
 * <pre>{@code
 * HttpTransportOptions options = HttpTransportOptions.builder()
 *         .bearerToken(System.getenv("GATEWAY_TOKEN"))
 *         .requestTimeout(Duration.ofSeconds(5))
 *         .build();
 * try (FerricStoreClient orders =
 *         FerricStoreClient.connect("https://flows.example.com", new JsonCodec(), options)) {
 *     orders.get("order-1001", "customer-7");
 * }
 * }</pre>
 *
 * @see FerricStoreClient#connect(String, Codec, HttpTransportOptions)
 */
public final class HttpTransportOptions {
    static final int DEFAULT_MAX_REQUEST_BYTES = 1024 * 1024;
    static final int DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024;
    static final int DEFAULT_MAX_BATCH_ITEMS = 1_000;
    static final int DEFAULT_MAX_CONCURRENT_REQUESTS = 100;
    static final int DEFAULT_MAX_PENDING_REQUESTS = 1_000;

    private final String bearerToken;
    private final String username;
    private final String password;
    private final Map<String, String> headers;
    private final Duration connectTimeout;
    private final Duration requestTimeout;
    private final int maxRequestBytes;
    private final int maxResponseBytes;
    private final int maxBatchItems;
    private final int maxConcurrentRequests;
    private final int maxPendingRequests;
    private final HttpClient.Version preferredVersion;
    private final HttpClient.Redirect redirects;
    private final SSLContext sslContext;
    private final HttpClient httpClient;
    private final boolean allowInsecureBasicAuthentication;
    private final boolean compact;

    private HttpTransportOptions(Builder builder) {
        bearerToken = builder.bearerToken;
        username = builder.username;
        password = builder.password;
        headers = Collections.unmodifiableMap(new LinkedHashMap<>(builder.headers));
        connectTimeout = builder.connectTimeout;
        requestTimeout = builder.requestTimeout;
        maxRequestBytes = builder.maxRequestBytes;
        maxResponseBytes = builder.maxResponseBytes;
        maxBatchItems = builder.maxBatchItems;
        maxConcurrentRequests = builder.maxConcurrentRequests;
        maxPendingRequests = builder.maxPendingRequests;
        preferredVersion = builder.preferredVersion;
        redirects = builder.redirects;
        sslContext = builder.sslContext;
        httpClient = builder.httpClient;
        allowInsecureBasicAuthentication = builder.allowInsecureBasicAuthentication;
        compact = builder.compact;
    }

    /**
     * The settings a client uses when you give none: no sign-in, 10 seconds to connect and 30
     * seconds per request. The servers want a user over HTTP, so this is for a gateway that signs
     * in for you; otherwise see {@link Builder#username(String)}.
     *
     * <pre>{@code
     * FerricStoreClient client = FerricStoreClient.connect(
     *         "https://gateway.example.com", new JsonCodec(), HttpTransportOptions.defaults());
     * }</pre>
     *
     * @return the default settings
     */
    public static HttpTransportOptions defaults() {
        return builder().build();
    }

    /**
     * Starts a set of options; everything you do not set keeps its default.
     *
     * <pre>{@code
     * HttpTransportOptions options =
     *         HttpTransportOptions.builder().requestTimeout(Duration.ofSeconds(5)).build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    String bearerToken() {
        return bearerToken;
    }

    String username() {
        return username;
    }

    String password() {
        return password;
    }

    Map<String, String> headers() {
        return headers;
    }

    Duration connectTimeout() {
        return connectTimeout;
    }

    Duration requestTimeout() {
        return requestTimeout;
    }

    int maxRequestBytes() {
        return maxRequestBytes;
    }

    int maxResponseBytes() {
        return maxResponseBytes;
    }

    int maxBatchItems() {
        return maxBatchItems;
    }

    int maxConcurrentRequests() {
        return maxConcurrentRequests;
    }

    int maxPendingRequests() {
        return maxPendingRequests;
    }

    HttpClient.Version preferredVersion() {
        return preferredVersion;
    }

    HttpClient.Redirect redirects() {
        return redirects;
    }

    SSLContext sslContext() {
        return sslContext;
    }

    HttpClient httpClient() {
        return httpClient;
    }

    boolean allowInsecureBasicAuthentication() {
        return allowInsecureBasicAuthentication;
    }

    boolean compact() {
        return compact;
    }

    /**
     * Collects the settings for {@link HttpTransportOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <p>Sign in with a user name and password over HTTPS:
     *
     * <pre>{@code
     * HttpTransportOptions options = HttpTransportOptions.builder()
     *         .username("orders-worker")
     *         .password(System.getenv("FERRICSTORE_PASSWORD"))
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private String bearerToken;
        private String username;
        private String password;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private Duration connectTimeout = Duration.ofSeconds(10);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private int maxRequestBytes = DEFAULT_MAX_REQUEST_BYTES;
        private int maxResponseBytes = DEFAULT_MAX_RESPONSE_BYTES;
        private int maxBatchItems = DEFAULT_MAX_BATCH_ITEMS;
        private int maxConcurrentRequests = DEFAULT_MAX_CONCURRENT_REQUESTS;
        private int maxPendingRequests = DEFAULT_MAX_PENDING_REQUESTS;
        private HttpClient.Version preferredVersion = HttpClient.Version.HTTP_1_1;
        private HttpClient.Redirect redirects = HttpClient.Redirect.ALWAYS;
        private SSLContext sslContext;
        private HttpClient httpClient;
        private boolean allowInsecureBasicAuthentication;
        private boolean compact;

        private Builder() {}

        /**
         * Signs in with {@code Authorization: Bearer <token>} on every request, for a gateway or
         * proxy that checks tokens.
         *
         * <p>Use either this or {@link #username(String)} with {@link #password(String)}, not both.
         * The client sends the same token for as long as it lives: connect a new client when the
         * token changes.
         *
         * @param value the token, without the word {@code Bearer}
         * @return this builder
         * @throws IllegalArgumentException if the token is blank or has a line break
         */
        public Builder bearerToken(String value) {
            bearerToken = nonBlank(value, "bearerToken");
            return this;
        }

        /**
         * Signs in as this ACL user with HTTP Basic authentication; {@link #password(String)} is
         * then required.
         *
         * <p>Over {@code http://} the password would travel in clear text, so the client refuses to
         * connect unless you also set {@link #allowInsecureBasicAuthentication(boolean)}.
         *
         * @param value the ACL user name; it cannot contain {@code ':'}
         * @return this builder
         * @throws IllegalArgumentException if the name is blank or has a line break
         */
        public Builder username(String value) {
            username = nonBlank(value, "username");
            return this;
        }

        /**
         * The password of the ACL user. Given without a user name it signs in as {@code default}.
         *
         * @param value the password; it may be empty, but not {@code null}
         * @return this builder
         * @throws IllegalArgumentException if the password is {@code null} or has a line break
         */
        public Builder password(String value) {
            if (value == null) {
                throw new IllegalArgumentException("password cannot be null");
            }
            rejectNewlines(value, "password");
            password = value;
            return this;
        }

        /**
         * Adds one header to every request, for example a tenant header that your gateway asks for.
         *
         * @param name the header name; the same name set twice keeps the last value
         * @param value the header value
         * @return this builder
         * @throws IllegalArgumentException if the name is blank, the value is {@code null}, or one
         *     of them has a line break
         */
        public Builder header(String name, String value) {
            String checkedName = nonBlank(name, "header name");
            String checkedValue = nonNull(value, "header value");
            rejectNewlines(checkedName, "header name");
            rejectNewlines(checkedValue, "header value");
            headers.put(checkedName, checkedValue);
            return this;
        }

        /**
         * Adds several headers to every request, next to those already set.
         *
         * @param values header names and values
         * @return this builder
         * @throws IllegalArgumentException if the map is {@code null} or one of the headers is not
         *     valid
         */
        public Builder headers(Map<String, String> values) {
            if (values == null) {
                throw new IllegalArgumentException("headers cannot be null");
            }
            values.forEach(this::header);
            return this;
        }

        /**
         * How long opening a connection may take. The default is 10 seconds.
         *
         * @param value a positive time; it has no effect together with {@link
         *     #httpClient(HttpClient)}
         * @return this builder
         * @throws IllegalArgumentException if the time is zero, negative or {@code null}
         */
        public Builder connectTimeout(Duration value) {
            connectTimeout = positive(value, "connectTimeout");
            return this;
        }

        /**
         * How long the client waits for the answer to one request. The default is 30 seconds.
         *
         * <p>When it runs out, the command may still have been carried out: the {@link
         * HttpTransportException} says so with {@link RequestDelivery#UNKNOWN}. A command that asks
         * the server to wait, such as a claim with {@code blockMs}, gets that time on top.
         *
         * @param value a positive time
         * @return this builder
         * @throws IllegalArgumentException if the time is zero, negative or {@code null}
         */
        public Builder requestTimeout(Duration value) {
            requestTimeout = positive(value, "requestTimeout");
            return this;
        }

        /**
         * The largest request body the client sends. The default is 1 MiB.
         *
         * <p>The client checks this before sending, so a request that is too large fails at once
         * and nothing is stored. The server has a limit of its own: raise both together.
         *
         * @param value a positive number of bytes
         * @return this builder
         * @throws IllegalArgumentException if the number is not positive
         */
        public Builder maxRequestBytes(int value) {
            maxRequestBytes = positive(value, "maxRequestBytes");
            return this;
        }

        /**
         * The largest answer the client reads. The default is 16 MiB.
         *
         * <p>It protects your program's memory. When a list or a query hits this limit, ask for
         * fewer records at a time before you raise it.
         *
         * @param value a positive number of bytes
         * @return this builder
         * @throws IllegalArgumentException if the number is not positive
         */
        public Builder maxResponseBytes(int value) {
            maxResponseBytes = positive(value, "maxResponseBytes");
            return this;
        }

        /**
         * How many commands one HTTP request may carry. The default is 1,000.
         *
         * <p>A pipeline with more commands is not split: it fails with an {@link
         * IllegalArgumentException} before anything is sent. Divide the work yourself, or raise the
         * limit here and on the server.
         *
         * @param value a positive number of commands
         * @return this builder
         * @throws IllegalArgumentException if the number is not positive
         */
        public Builder maxBatchItems(int value) {
            maxBatchItems = positive(value, "maxBatchItems");
            return this;
        }

        /**
         * How many requests may be on the way at the same time. The default is 100.
         *
         * <p>More requests wait in a queue; {@link #maxPendingRequests(int)} limits that queue.
         *
         * @param value a positive number of requests
         * @return this builder
         * @throws IllegalArgumentException if the number is not positive
         */
        public Builder maxConcurrentRequests(int value) {
            maxConcurrentRequests = positive(value, "maxConcurrentRequests");
            return this;
        }

        /**
         * How many requests may wait for a free slot when {@link #maxConcurrentRequests(int)} are
         * already on the way. The default is 1,000.
         *
         * <p>One more fails at once instead of filling your program's memory. Nothing was sent
         * then, so you can try again later.
         *
         * @param value a positive number of requests
         * @return this builder
         * @throws IllegalArgumentException if the number is not positive
         */
        public Builder maxPendingRequests(int value) {
            maxPendingRequests = positive(value, "maxPendingRequests");
            return this;
        }

        /**
         * The HTTP version to ask for. The default is HTTP/1.1.
         *
         * <p>With HTTP/2 the requests share one connection, which helps when many run at the same
         * time and the server or gateway supports it. {@link
         * FerricStoreClient#observedHttpVersion()} tells which version was used in the end.
         *
         * @param value the version to ask for
         * @return this builder
         * @throws IllegalArgumentException if the version is {@code null}
         */
        public Builder preferredVersion(HttpClient.Version value) {
            if (value == null) {
                throw new IllegalArgumentException("preferredVersion cannot be null");
            }
            preferredVersion = value;
            return this;
        }

        /**
         * Whether the client follows redirects. The default is {@code ALWAYS}.
         *
         * <p><strong>Your credentials are sent to the address a redirect points to, also when that
         * is another host.</strong> Set {@code NEVER} when you do not trust every place the
         * endpoint can send you to.
         *
         * @param value when to follow a redirect
         * @return this builder
         * @throws IllegalArgumentException if the value is {@code null}
         */
        public Builder redirects(HttpClient.Redirect value) {
            if (value == null) {
                throw new IllegalArgumentException("redirects cannot be null");
            }
            redirects = value;
            return this;
        }

        /**
         * The certificates to use for {@code https://}: your own certificate authority, or a client
         * certificate. Without this the certificates of the Java runtime are used.
         *
         * @param value the TLS settings, or {@code null} for those of the Java runtime
         * @return this builder
         */
        public Builder sslContext(SSLContext value) {
            sslContext = value;
            return this;
        }

        /**
         * Uses an {@link HttpClient} you made yourself, for example one with a proxy.
         *
         * <p>Its own connect timeout, TLS settings, HTTP version and redirect rule then count, and
         * those set here have no effect. You also stay responsible for closing it.
         *
         * @param value your client
         * @return this builder
         * @throws IllegalArgumentException if the client is {@code null}
         */
        public Builder httpClient(HttpClient value) {
            if (value == null) {
                throw new IllegalArgumentException("httpClient cannot be null");
            }
            httpClient = value;
            return this;
        }

        /**
         * Allows a user name and password over plain {@code http://}, which the client otherwise
         * refuses.
         *
         * <p>Turn it on only where nobody can read the traffic: on your own machine, or behind a
         * proxy on the same host that adds TLS.
         *
         * @param value {@code true} to allow it; the default is {@code false}
         * @return this builder
         */
        public Builder allowInsecureBasicAuthentication(boolean value) {
            allowInsecureBasicAuthentication = value;
            return this;
        }

        /**
         * Sends requests in a smaller binary form (MessagePack) instead of JSON.
         *
         * <p>It saves bytes with binary or large payloads. Keep the default when a gateway or a log
         * has to read the requests.
         *
         * @param value {@code true} for the binary form; the default is {@code false}, which is
         *     JSON
         * @return this builder
         */
        public Builder compact(boolean value) {
            compact = value;
            return this;
        }

        /**
         * Checks the settings and makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#connect(String, Codec,
         *     HttpTransportOptions)}
         * @throws IllegalArgumentException if a user name has no password or contains {@code ':'},
         *     or if more than one kind of sign-in is set: a token, a user name with a password, or
         *     an {@code Authorization} header
         */
        public HttpTransportOptions build() {
            boolean authorizationHeader =
                    headers.keySet().stream().anyMatch("authorization"::equalsIgnoreCase);
            boolean basic = username != null || password != null;
            if (username != null && password == null) {
                throw new IllegalArgumentException("username requires password");
            }
            if (username != null && username.contains(":")) {
                throw new IllegalArgumentException("username cannot contain ':'");
            }
            if (bearerToken != null && basic) {
                throw new IllegalArgumentException(
                        "bearerToken and username/password are mutually exclusive");
            }
            if (authorizationHeader && (bearerToken != null || basic)) {
                throw new IllegalArgumentException(
                        "explicit authentication and an Authorization header are mutually exclusive");
            }
            return new HttpTransportOptions(this);
        }

        private static Duration positive(Duration value, String name) {
            if (value == null || value.isZero() || value.isNegative()) {
                throw new IllegalArgumentException(name + " must be positive");
            }
            return value;
        }

        private static int positive(int value, String name) {
            if (value <= 0) {
                throw new IllegalArgumentException(name + " must be positive");
            }
            return value;
        }

        private static String nonBlank(String value, String name) {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(name + " must not be blank");
            }
            rejectNewlines(value, name);
            return value;
        }

        private static String nonNull(String value, String name) {
            if (value == null) {
                throw new IllegalArgumentException(name + " cannot be null");
            }
            return value;
        }

        private static void rejectNewlines(String value, String name) {
            if (value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
                throw new IllegalArgumentException(name + " cannot contain newlines");
            }
        }
    }
}
