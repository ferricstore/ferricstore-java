package com.ferricstore.spring;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The settings under {@code ferricstore} in {@code application.yml} or {@code
 * application.properties}. Spring fills them in; you rarely touch this class yourself.
 *
 * <p>A server in another data centre, with JSON payloads:
 *
 * <pre>
 * ferricstore:
 *   url: ferrics://orders-worker:${FERRICSTORE_PASSWORD}@flows.example.com:6389
 *   codec: JSON
 * </pre>
 *
 * <p>Read the settings in a bean of yours, for example to log where the application connects:
 *
 * <pre>{@code
 * @Component
 * class ConnectionLog {
 *     ConnectionLog(FerricStoreProperties settings) {
 *         System.out.println("payloads are stored as " + settings.getCodec());
 *     }
 * }
 * }</pre>
 */
@ConfigurationProperties(prefix = "ferricstore")
public class FerricStoreProperties {
    /** Native FerricStore URL used by the SDK client. */
    private String url = "ferric://127.0.0.1:6388";

    /** Codec used for payloads, results, and named values. */
    private CodecMode codec = CodecMode.RAW;

    /** HTTP/HTTPS transport settings; ignored for native TCP/TLS URLs. */
    private final Http http = new Http();

    /** Native TCP/TLS transport settings; ignored for HTTP/HTTPS URLs. */
    private final Native nativeTransport = new Native();

    /** Makes the default settings: a server on this machine, and payloads stored as raw bytes. */
    @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
    public FerricStoreProperties() {}

    /**
     * Where the server is, {@code ferricstore.url}.
     *
     * @return the address; it can contain a password, so do not log it
     */
    public String getUrl() {
        return url;
    }

    /**
     * Sets where the server is, {@code ferricstore.url}. The scheme decides how the client talks to
     * it: {@code ferric://} and {@code ferrics://} (with TLS) for the native protocol, {@code
     * http://} and {@code https://} for HTTP.
     *
     * @param url the address; the default is {@code ferric://127.0.0.1:6388}
     */
    public void setUrl(String url) {
        this.url = url;
    }

    /**
     * How payloads, results and named values are stored, {@code ferricstore.codec}.
     *
     * @return the codec
     */
    public CodecMode getCodec() {
        return codec;
    }

    /**
     * Sets how payloads, results and named values are stored, {@code ferricstore.codec}. Every
     * program that works on the same Flows needs the same one. A {@link com.ferricstore.Codec} bean
     * of yours makes this setting ineffective.
     *
     * @param codec the codec; the default is {@code RAW}, and {@code JSON} is right for most
     *     applications
     */
    public void setCodec(CodecMode codec) {
        this.codec = codec;
    }

    /**
     * The settings under {@code ferricstore.http}. They count only when the URL starts with {@code
     * http://} or {@code https://}.
     *
     * @return the HTTP settings, which you can change
     */
    public Http getHttp() {
        return http;
    }

    /**
     * The settings under {@code ferricstore.native}. They count only when the URL starts with
     * {@code ferric://} or {@code ferrics://}.
     *
     * @return the settings for the native protocol, which you can change
     */
    public Native getNative() {
        return nativeTransport;
    }

    /**
     * The settings under {@code ferricstore.http}: sign-in, timeouts and size limits of a client
     * that uses HTTP.
     *
     * <p>Certificates are not among them. For your own certificate authority, declare an {@link
     * com.ferricstore.HttpTransportOptions} bean; the settings here are then not used.
     *
     * <p>A gateway that asks for a token:
     *
     * <pre>
     * ferricstore:
     *   url: https://flows.example.com
     *   http:
     *     bearer-token: ${GATEWAY_TOKEN}
     *     request-timeout: 5s
     * </pre>
     *
     * <p>The same in Java, with a certificate authority of your own:
     *
     * <pre>{@code
     * @Configuration
     * class FlowServer {
     *     @Bean
     *     HttpTransportOptions flowServerOptions(SSLContext companyCertificates) {
     *         return HttpTransportOptions.builder()
     *                 .bearerToken(System.getenv("GATEWAY_TOKEN"))
     *                 .sslContext(companyCertificates)
     *                 .build();
     *     }
     * }
     * }</pre>
     */
    public static class Http {
        private String bearerToken;
        private String username;
        private String password;
        private Map<String, String> headers = new LinkedHashMap<>();
        private Duration connectTimeout = Duration.ofSeconds(10);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private int maxRequestBytes = 1_048_576;
        private int maxResponseBytes = 16_777_216;
        private int maxBatchItems = 1_000;
        private int maxConcurrentRequests = 100;
        private int maxPendingRequests = 1_000;
        private HttpClient.Redirect redirects = HttpClient.Redirect.ALWAYS;
        private boolean allowInsecureBasicAuthentication;
        private boolean compact;

        /**
         * Makes the default settings: no sign-in, 10 seconds to connect and 30 seconds per request.
         */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Http() {}

        /**
         * The token for a gateway that checks one, {@code ferricstore.http.bearer-token}.
         *
         * @return the token, or {@code null} when none is set
         */
        public String getBearerToken() {
            return bearerToken;
        }

        /**
         * Sets the token that goes with every request, {@code ferricstore.http.bearer-token}. Use
         * either a token or a user name, not both.
         *
         * @param bearerToken the token, without the word {@code Bearer}; blank means none
         */
        public void setBearerToken(String bearerToken) {
            this.bearerToken = bearerToken;
        }

        /**
         * The ACL user the client signs in as, {@code ferricstore.http.username}.
         *
         * @return the user name, or {@code null} when none is set
         */
        public String getUsername() {
            return username;
        }

        /**
         * Sets the ACL user the client signs in as, {@code ferricstore.http.username}. It needs a
         * password too, and {@code https://} unless you allow otherwise with {@code
         * allow-insecure-basic-authentication}.
         *
         * @param username the user name; blank means that the client does not sign in, even when a
         *     password is set
         */
        public void setUsername(String username) {
            this.username = username;
        }

        /**
         * The password of the ACL user, {@code ferricstore.http.password}.
         *
         * @return the password, or {@code null} when none is set
         */
        public String getPassword() {
            return password;
        }

        /**
         * Sets the password of the ACL user, {@code ferricstore.http.password}. Take it from the
         * environment, not from a file in your repository. It has no effect without a user name.
         *
         * @param password the password
         */
        public void setPassword(String password) {
            this.password = password;
        }

        /**
         * Headers that go with every request, {@code ferricstore.http.headers}.
         *
         * @return names and values; empty when none are set
         */
        public Map<String, String> getHeaders() {
            return headers;
        }

        /**
         * Sets headers that go with every request, {@code ferricstore.http.headers}, such as a
         * tenant header your gateway asks for. An {@code Authorization} header cannot be combined
         * with a token or a user name.
         *
         * @param headers names and values
         */
        public void setHeaders(Map<String, String> headers) {
            this.headers = new LinkedHashMap<>(headers);
        }

        /**
         * How long opening a connection may take, {@code ferricstore.http.connect-timeout}.
         *
         * @return the time
         */
        public Duration getConnectTimeout() {
            return connectTimeout;
        }

        /**
         * Sets how long opening a connection may take, {@code ferricstore.http.connect-timeout}.
         *
         * @param connectTimeout a positive time; the default is 10 seconds
         */
        public void setConnectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
        }

        /**
         * How long the client waits for an answer, {@code ferricstore.http.request-timeout}.
         *
         * @return the time
         */
        public Duration getRequestTimeout() {
            return requestTimeout;
        }

        /**
         * Sets how long the client waits for an answer, {@code ferricstore.http.request-timeout}.
         * When it runs out, the command may still have been carried out.
         *
         * @param requestTimeout a positive time; the default is 30 seconds
         */
        public void setRequestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
        }

        /**
         * The largest request the client sends, {@code ferricstore.http.max-request-bytes}.
         *
         * @return the limit in bytes
         */
        public int getMaxRequestBytes() {
            return maxRequestBytes;
        }

        /**
         * Sets the largest request the client sends, {@code ferricstore.http.max-request-bytes}.
         * The server has a limit of its own: raise both together.
         *
         * @param maxRequestBytes a positive number of bytes; the default is 1,048,576 (1 MiB)
         */
        public void setMaxRequestBytes(int maxRequestBytes) {
            this.maxRequestBytes = maxRequestBytes;
        }

        /**
         * The largest answer the client reads, {@code ferricstore.http.max-response-bytes}.
         *
         * @return the limit in bytes
         */
        public int getMaxResponseBytes() {
            return maxResponseBytes;
        }

        /**
         * Sets the largest answer the client reads, {@code ferricstore.http.max-response-bytes}.
         * When a list hits it, ask for fewer records at a time first.
         *
         * @param maxResponseBytes a positive number of bytes; the default is 16,777,216 (16 MiB)
         */
        public void setMaxResponseBytes(int maxResponseBytes) {
            this.maxResponseBytes = maxResponseBytes;
        }

        /**
         * How many commands one request may carry, {@code ferricstore.http.max-batch-items}.
         *
         * @return the limit
         */
        public int getMaxBatchItems() {
            return maxBatchItems;
        }

        /**
         * Sets how many commands one request may carry, {@code ferricstore.http.max-batch-items}. A
         * pipeline with more commands fails before anything is sent.
         *
         * @param maxBatchItems a positive number; the default is 1,000
         */
        public void setMaxBatchItems(int maxBatchItems) {
            this.maxBatchItems = maxBatchItems;
        }

        /**
         * How many requests may be on the way at the same time, {@code
         * ferricstore.http.max-concurrent-requests}.
         *
         * @return the limit
         */
        public int getMaxConcurrentRequests() {
            return maxConcurrentRequests;
        }

        /**
         * Sets how many requests may be on the way at the same time, {@code
         * ferricstore.http.max-concurrent-requests}. More of them wait.
         *
         * @param maxConcurrentRequests a positive number; the default is 100
         */
        public void setMaxConcurrentRequests(int maxConcurrentRequests) {
            this.maxConcurrentRequests = maxConcurrentRequests;
        }

        /**
         * How many requests may wait for a free slot, {@code
         * ferricstore.http.max-pending-requests}.
         *
         * @return the limit
         */
        public int getMaxPendingRequests() {
            return maxPendingRequests;
        }

        /**
         * Sets how many requests may wait for a free slot, {@code
         * ferricstore.http.max-pending-requests}. One more fails at once and is not sent.
         *
         * @param maxPendingRequests a positive number; the default is 1,000
         */
        public void setMaxPendingRequests(int maxPendingRequests) {
            this.maxPendingRequests = maxPendingRequests;
        }

        /**
         * Whether the client follows redirects, {@code ferricstore.http.redirects}.
         *
         * @return when it does
         */
        public HttpClient.Redirect getRedirects() {
            return redirects;
        }

        /**
         * Sets whether the client follows redirects, {@code ferricstore.http.redirects}. Your
         * credentials go to the address a redirect points to, also on another host; choose {@code
         * NEVER} when you do not want that.
         *
         * @param redirects {@code ALWAYS} (the default), {@code NORMAL} (not from HTTPS to HTTP) or
         *     {@code NEVER}
         */
        public void setRedirects(HttpClient.Redirect redirects) {
            this.redirects = redirects;
        }

        /**
         * Whether a password may travel over plain {@code http://}, {@code
         * ferricstore.http.allow-insecure-basic-authentication}.
         *
         * @return {@code true} if it may
         */
        public boolean isAllowInsecureBasicAuthentication() {
            return allowInsecureBasicAuthentication;
        }

        /**
         * Sets whether a password may travel over plain {@code http://}, {@code
         * ferricstore.http.allow-insecure-basic-authentication}. Allow it only on your own machine,
         * or behind a proxy on the same host that adds TLS.
         *
         * @param value {@code true} to allow it; the default is {@code false}, and the application
         *     then does not start with such a URL
         */
        public void setAllowInsecureBasicAuthentication(boolean value) {
            allowInsecureBasicAuthentication = value;
        }

        /**
         * Whether requests use the smaller binary form, {@code ferricstore.http.compact}.
         *
         * @return {@code true} for MessagePack, {@code false} for JSON
         */
        public boolean isCompact() {
            return compact;
        }

        /**
         * Sets whether requests use a smaller binary form (MessagePack) instead of JSON, {@code
         * ferricstore.http.compact}. It does not change how your payloads are stored.
         *
         * @param value {@code true} for the binary form; the default is {@code false}
         */
        public void setCompact(boolean value) {
            compact = value;
        }
    }

    /**
     * The settings under {@code ferricstore.native}: limits of a client that uses the native
     * protocol. The user name and password belong in the URL. For TLS certificates and the other
     * settings declare a {@link com.ferricstore.NativeTransportOptions} bean; this class is then
     * not used.
     *
     * <p>More settings than the properties offer:
     *
     * <pre>{@code
     * @Configuration
     * class FlowServer {
     *     @Bean
     *     NativeTransportOptions flowServerOptions(SSLContext companyCertificates) {
     *         return NativeTransportOptions.builder()
     *                 .sslContext(companyCertificates)
     *                 .maxPendingRequests(4_096)
     *                 .build();
     *     }
     * }
     * }</pre>
     */
    public static class Native {
        private int maxPendingRequests = 1_024;

        /** Makes the default settings. */
        @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
        public Native() {}

        /**
         * How many commands may wait for their answer at the same time, {@code
         * ferricstore.native.max-pending-requests}.
         *
         * @return the limit
         */
        public int getMaxPendingRequests() {
            return maxPendingRequests;
        }

        /**
         * Sets how many commands may wait for their answer at the same time, {@code
         * ferricstore.native.max-pending-requests}. One more fails at once and is not sent.
         *
         * @param maxPendingRequests a positive number; the default is 1,024
         */
        public void setMaxPendingRequests(int maxPendingRequests) {
            this.maxPendingRequests = maxPendingRequests;
        }
    }

    /**
     * How the client turns your objects into the bytes the server stores: the values of {@code
     * ferricstore.codec}.
     *
     * <p>What each of them makes, by hand:
     *
     * <pre>{@code
     * byte[] json = new JsonCodec().encode(Map.of("order", 1001)); // {"order":1001}
     * byte[] text = new StringCodec().encode("order 1001");
     * }</pre>
     */
    public enum CodecMode {
        /**
         * Bytes stay as they are, and anything else is stored as its {@code toString()}. Payloads
         * come back as {@code byte[]}. <strong>This is the default, so set {@code JSON} before you
         * store maps or records</strong>: a map would be stored as text that nothing can read back.
         */
        RAW,
        /**
         * Objects are stored as JSON and come back as maps, lists, texts and numbers. Right for
         * most applications, and readable for programs in other languages.
         */
        JSON,
        /** Everything is stored as text and comes back as a {@code String}. */
        STRING
    }
}
