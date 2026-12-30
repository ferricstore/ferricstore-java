package com.ferricstore;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Settings for issuing a scoped temporary login with {@link
 * FerricStoreClient#issueTemporaryLogin(IssueTemporaryLoginOptions)}.
 *
 * <p>Set {@link Builder#maxSeconds(long)} to allow workers using this login to renew it
 * automatically up to that ceiling, and {@link Builder#types(String...)} to restrict which Flow
 * types the login may touch.
 *
 * <pre>{@code
 * IssueTemporaryLoginOptions options = IssueTemporaryLoginOptions.builder(300)
 *         .maxSeconds(3_600)
 *         .name("mailer")
 *         .types("send-email", "send-sms")
 *         .rules("~acme:*", "+@worker")
 *         .build();
 * TemporaryLogin login = client.issueTemporaryLogin(options);
 * }</pre>
 *
 * @param ttlSeconds initial lifetime in seconds, from 1 to {@value #MAX_LIFETIME_SECONDS}
 * @param maxSeconds optional maximum self-renewal lifetime in seconds, from {@code ttlSeconds} to
 *     {@value #MAX_LIFETIME_SECONDS}; {@code null} disables self-renewal
 * @param name optional username prefix, 1 to 64 ASCII characters in {@code [A-Za-z0-9._-]+}; {@code
 *     null} uses the server default prefix
 * @param types optional Flow types this login is scoped to; each non-empty and up to 128 UTF-8
 *     bytes
 * @param rules non-empty list of ACL rules (such as {@code "~acme:*"} and {@code "+@worker"})
 */
public record IssueTemporaryLoginOptions(
        long ttlSeconds, Long maxSeconds, String name, List<String> types, List<String> rules) {
    /** Maximum lifetime allowed by the server in seconds (7 days). */
    public static final long MAX_LIFETIME_SECONDS = 604_800L;

    private static final int MAX_NAME_LENGTH = 64;
    private static final int MAX_TYPE_BYTES = 128;

    /**
     * Checks every option and defensively copies the lists.
     *
     * <pre>{@code
     * IssueTemporaryLoginOptions options = new IssueTemporaryLoginOptions(
     *         300, 3_600L, "mailer", List.of("send-email"), List.of("~acme:*", "+@worker"));
     * }</pre>
     *
     * @throws IllegalArgumentException if any value is missing or out of range
     */
    public IssueTemporaryLoginOptions {
        validateTtlSeconds(ttlSeconds);
        if (maxSeconds != null && (maxSeconds < ttlSeconds || maxSeconds > MAX_LIFETIME_SECONDS)) {
            throw new IllegalArgumentException(
                    "maxSeconds must be between ttlSeconds ("
                            + ttlSeconds
                            + ") and "
                            + MAX_LIFETIME_SECONDS);
        }
        if (name != null) {
            validateName(name);
        }
        types = validateAndCopyTypes(types);
        rules = validateAndCopyRules(rules);
    }

    /**
     * Starts a builder without a TTL yet; call {@link Builder#ttlSeconds(long)} before {@link
     * Builder#build()}.
     *
     * <pre>{@code
     * IssueTemporaryLoginOptions options = IssueTemporaryLoginOptions.builder()
     *         .ttlSeconds(300)
     *         .rules("~acme:*", "+@worker")
     *         .build();
     * }</pre>
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder(0L);
    }

    /**
     * Starts a builder with the required initial TTL in seconds.
     *
     * <pre>{@code
     * IssueTemporaryLoginOptions options = IssueTemporaryLoginOptions.builder(300)
     *         .maxSeconds(3_600)
     *         .rules("~acme:*", "+@worker")
     *         .build();
     * }</pre>
     *
     * @param ttlSeconds initial lifetime in seconds, from 1 to {@value #MAX_LIFETIME_SECONDS}
     * @return a new builder
     */
    public static Builder builder(long ttlSeconds) {
        return new Builder(ttlSeconds);
    }

    static void validateTtlSeconds(long ttlSeconds) {
        if (ttlSeconds < 1L || ttlSeconds > MAX_LIFETIME_SECONDS) {
            throw new IllegalArgumentException(
                    "ttlSeconds must be between 1 and " + MAX_LIFETIME_SECONDS);
        }
    }

    private static void validateName(String value) {
        if (value.isEmpty() || value.length() > MAX_NAME_LENGTH) {
            throw new IllegalArgumentException(
                    "name must be between 1 and " + MAX_NAME_LENGTH + " ASCII characters");
        }
        for (int index = 0; index < value.length(); index++) {
            char ch = value.charAt(index);
            boolean allowed =
                    (ch >= 'A' && ch <= 'Z')
                            || (ch >= 'a' && ch <= 'z')
                            || (ch >= '0' && ch <= '9')
                            || ch == '.'
                            || ch == '_'
                            || ch == '-';
            if (!allowed) {
                throw new IllegalArgumentException(
                        "name must match [A-Za-z0-9._-]+ (1..64 ASCII characters)");
            }
        }
    }

    private static List<String> validateAndCopyTypes(List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<String> copy = new ArrayList<>(raw.size());
        for (String type : raw) {
            if (type == null || type.isBlank()) {
                throw new IllegalArgumentException("type must not be blank");
            }
            if (type.getBytes(StandardCharsets.UTF_8).length > MAX_TYPE_BYTES) {
                throw new IllegalArgumentException(
                        "type must not exceed " + MAX_TYPE_BYTES + " UTF-8 bytes");
            }
            copy.add(type);
        }
        return List.copyOf(copy);
    }

    private static List<String> validateAndCopyRules(List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            throw new IllegalArgumentException("rules must not be empty");
        }
        List<String> copy = new ArrayList<>(raw.size());
        for (String rule : raw) {
            if (rule == null || rule.isBlank()) {
                throw new IllegalArgumentException("rule must not be blank");
            }
            copy.add(rule);
        }
        return List.copyOf(copy);
    }

    /**
     * Collects the settings for {@link IssueTemporaryLoginOptions}. Every method returns this
     * builder so calls can be chained.
     *
     * <pre>{@code
     * IssueTemporaryLoginOptions options = IssueTemporaryLoginOptions.builder(600)
     *         .maxSeconds(7_200)
     *         .name("mailer")
     *         .type("send-email")
     *         .rule("~acme:*")
     *         .rule("+@worker")
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private long ttlSeconds;
        private Long maxSeconds;
        private String name;
        private final List<String> types = new ArrayList<>();
        private final List<String> rules = new ArrayList<>();

        private Builder(long ttlSeconds) {
            this.ttlSeconds = ttlSeconds;
        }

        /**
         * Sets the initial lifetime in seconds.
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions.builder().ttlSeconds(600).rule("+@worker").build();
         * }</pre>
         *
         * @param value seconds, from 1 to {@value #MAX_LIFETIME_SECONDS}
         * @return this builder
         */
        public Builder ttlSeconds(long value) {
            this.ttlSeconds = value;
            return this;
        }

        /**
         * Sets the maximum lifetime in seconds for automatic self-renewal ({@code MAX}).
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions.builder(300)
         *         .maxSeconds(3_600)
         *         .rules("~acme:*", "+@worker")
         *         .build();
         * }</pre>
         *
         * @param value seconds, from {@code ttlSeconds} to {@value #MAX_LIFETIME_SECONDS}
         * @return this builder
         */
        public Builder maxSeconds(long value) {
            this.maxSeconds = value;
            return this;
        }

        /**
         * Sets an optional human-readable prefix for the generated username ({@code NAME}).
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions.builder(300)
         *         .name("mailer")
         *         .rules("~acme:*", "+@worker")
         *         .build();
         * }</pre>
         *
         * @param value 1 to 64 ASCII characters matching {@code [A-Za-z0-9._-]+}
         * @return this builder
         */
        public Builder name(String value) {
            this.name = value;
            return this;
        }

        /**
         * Adds one Flow type restriction ({@code TYPE <type>}).
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions.builder(300)
         *         .type("send-email")
         *         .rules("~acme:*", "+@worker")
         *         .build();
         * }</pre>
         *
         * @param value non-blank Flow type name, up to 128 UTF-8 bytes
         * @return this builder
         */
        public Builder type(String value) {
            this.types.add(value);
            return this;
        }

        /**
         * Adds several Flow type restrictions; each is emitted as its own {@code TYPE <t>} pair.
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions.builder(300)
         *         .types(List.of("send-email", "send-sms"))
         *         .rules("~acme:*", "+@worker")
         *         .build();
         * }</pre>
         *
         * @param values non-blank Flow type names, each up to 128 UTF-8 bytes
         * @return this builder
         * @throws IllegalArgumentException if {@code values} is {@code null}
         */
        public Builder types(List<String> values) {
            if (values == null) {
                throw new IllegalArgumentException("types cannot be null");
            }
            this.types.addAll(values);
            return this;
        }

        /**
         * Adds several Flow type restrictions; each is emitted as its own {@code TYPE <t>} pair.
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions.builder(300)
         *         .types("send-email", "send-sms")
         *         .rules("~acme:*", "+@worker")
         *         .build();
         * }</pre>
         *
         * @param values non-blank Flow type names, each up to 128 UTF-8 bytes
         * @return this builder
         * @throws IllegalArgumentException if {@code values} is {@code null}
         */
        public Builder types(String... values) {
            if (values == null) {
                throw new IllegalArgumentException("types cannot be null");
            }
            for (String value : values) {
                this.types.add(value);
            }
            return this;
        }

        /**
         * Adds one ACL rule (such as {@code "~acme:*"} or {@code "+@worker"}).
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions.builder(300)
         *         .rule("~acme:*")
         *         .rule("+@worker")
         *         .build();
         * }</pre>
         *
         * @param value non-blank ACL rule
         * @return this builder
         */
        public Builder rule(String value) {
            this.rules.add(value);
            return this;
        }

        /**
         * Adds several ACL rules.
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions.builder(300)
         *         .rules(List.of("~acme:*", "+@worker"))
         *         .build();
         * }</pre>
         *
         * @param values non-blank ACL rules
         * @return this builder
         * @throws IllegalArgumentException if {@code values} is {@code null}
         */
        public Builder rules(List<String> values) {
            if (values == null) {
                throw new IllegalArgumentException("rules cannot be null");
            }
            this.rules.addAll(values);
            return this;
        }

        /**
         * Adds several ACL rules.
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions.builder(300)
         *         .rules("~acme:*", "+@worker")
         *         .build();
         * }</pre>
         *
         * @param values non-blank ACL rules
         * @return this builder
         * @throws IllegalArgumentException if {@code values} is {@code null}
         */
        public Builder rules(String... values) {
            if (values == null) {
                throw new IllegalArgumentException("rules cannot be null");
            }
            for (String value : values) {
                this.rules.add(value);
            }
            return this;
        }

        /**
         * Checks the settings and builds the options.
         *
         * <pre>{@code
         * IssueTemporaryLoginOptions options = IssueTemporaryLoginOptions.builder(300)
         *         .rules("~acme:*", "+@worker")
         *         .build();
         * }</pre>
         *
         * @return the validated options, ready for {@link
         *     FerricStoreClient#issueTemporaryLogin(IssueTemporaryLoginOptions)}
         * @throws IllegalArgumentException if any value is missing or out of range
         */
        public IssueTemporaryLoginOptions build() {
            return new IssueTemporaryLoginOptions(ttlSeconds, maxSeconds, name, types, rules);
        }
    }
}
