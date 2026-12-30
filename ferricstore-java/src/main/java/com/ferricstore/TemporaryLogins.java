package com.ferricstore;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Wire encoding, response decoding, and error translation for temporary login ACL commands. */
final class TemporaryLogins {
    static final String MAX_TTL_ARG =
            Long.toString(IssueTemporaryLoginOptions.MAX_LIFETIME_SECONDS);

    private TemporaryLogins() {}

    static List<Object> issueCommand(IssueTemporaryLoginOptions options) {
        Objects.requireNonNull(options, "options cannot be null");
        List<Object> cmd = new ArrayList<>();
        cmd.add("ACL");
        cmd.add("ISSUE");
        cmd.add("TTL");
        cmd.add(Long.toString(options.ttlSeconds()));
        if (options.maxSeconds() != null) {
            cmd.add("MAX");
            cmd.add(Long.toString(options.maxSeconds()));
        }
        if (options.name() != null) {
            cmd.add("NAME");
            cmd.add(options.name());
        }
        for (String type : options.types()) {
            cmd.add("TYPE");
            cmd.add(type);
        }
        cmd.addAll(options.rules());
        return cmd;
    }

    static List<Object> renewCommand(String username, long ttlSeconds) {
        FlowValidation.requireText(username, "username");
        IssueTemporaryLoginOptions.validateTtlSeconds(ttlSeconds);
        return List.of("ACL", "RENEW", username, "TTL", Long.toString(ttlSeconds));
    }

    static List<Object> revokeCommand(RevokeTemporaryLoginsOptions options) {
        Objects.requireNonNull(options, "options cannot be null");
        List<Object> cmd = new ArrayList<>();
        cmd.add("ACL");
        cmd.add("REVOKE");
        if (options.revokeAll()) {
            cmd.add("ALL");
            if (options.issuer() != null) {
                cmd.add("BY");
                cmd.add(options.issuer());
            }
        } else {
            cmd.addAll(options.usernames());
        }
        return cmd;
    }

    static List<Object> listCommand(ListTemporaryLoginsOptions options) {
        Objects.requireNonNull(options, "options cannot be null");
        if (options.includeAll()) {
            return List.of("ACL", "ISSUED", "ALL");
        }
        if (options.issuer() != null) {
            return List.of("ACL", "ISSUED", "BY", options.issuer());
        }
        return List.of("ACL", "ISSUED");
    }

    static TemporaryLogin parseIssued(Object raw) {
        Map<String, Object> map = Resp.map(raw);
        String username = requiredString(map, "username", "ACL ISSUE");
        String password = requiredString(map, "password", "ACL ISSUE");
        long expiresAtMs = requiredLong(map, "expires_at_ms", "ACL ISSUE");
        Long maxExpiresAtMs = optionalLong(map.get("max_expires_at_ms"), "max_expires_at_ms");
        return new TemporaryLogin(username, password, expiresAtMs, maxExpiresAtMs);
    }

    static RenewReply parseRenewReply(Object raw) {
        Map<String, Object> map = Resp.map(raw);
        String username = requiredString(map, "username", "ACL RENEW");
        long expiresAtMs = requiredLong(map, "expires_at_ms", "ACL RENEW");
        Long maxExpiresAtMs = optionalLong(map.get("max_expires_at_ms"), "max_expires_at_ms");
        Long serverNowMs = optionalPositiveLong(map.get("server_now_ms"));
        Long remainingMs = optionalPositiveLong(map.get("remaining_ms"));
        Long ttlMs = optionalPositiveLong(map.get("ttl_ms"));
        return new RenewReply(
                new TemporaryLoginRenewal(username, expiresAtMs, maxExpiresAtMs),
                serverNowMs,
                remainingMs,
                ttlMs);
    }

    static List<IssuedTemporaryLogin> parseIssuedList(Object raw) {
        if (raw == null) {
            return List.of();
        }
        if (!(raw instanceof List<?> items)) {
            throw new FerricStoreException(
                    "expected ACL ISSUED list response, got " + raw.getClass().getSimpleName());
        }
        List<IssuedTemporaryLogin> result = new ArrayList<>(items.size());
        for (Object item : items) {
            Map<String, Object> map = Resp.map(item);
            String username = requiredString(map, "username", "ACL ISSUED");
            String issuer = requiredString(map, "issuer", "ACL ISSUED");
            long expiresAtMs = requiredLong(map, "expires_at_ms", "ACL ISSUED");
            Long maxExpiresAtMs = optionalLong(map.get("max_expires_at_ms"), "max_expires_at_ms");
            String rules = decodeRules(map.get("rules"));
            result.add(
                    new IssuedTemporaryLogin(username, issuer, expiresAtMs, maxExpiresAtMs, rules));
        }
        return List.copyOf(result);
    }

    static FerricStoreException translateError(String subcommand, FerricStoreException error) {
        String message = error.getMessage();
        String lower = message == null ? "" : message.toLowerCase(Locale.ROOT);
        if (lower.contains("unknown subcommand")) {
            return new FerricStoreException(
                    "FerricStore server does not support temporary logins (ACL "
                            + subcommand
                            + "); upgrade to ferricstore2 0.2.17 or newer: "
                            + message,
                    error);
        }
        if (lower.contains("format level") || lower.contains("cluster.upgrade finalize")) {
            return new FerricStoreException(
                    "FerricStore cluster group has not finalized upgrade for temporary logins "
                            + "(send CLUSTER.UPGRADE FINALIZE): "
                            + message,
                    error);
        }
        return error;
    }

    private static String decodeRules(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof List<?> list) {
            StringBuilder joined = new StringBuilder();
            for (Object entry : list) {
                String token = Resp.string(entry);
                if (!token.isEmpty()) {
                    if (joined.length() > 0) {
                        joined.append(' ');
                    }
                    joined.append(token);
                }
            }
            return joined.toString();
        }
        return Resp.string(value);
    }

    private static String requiredString(Map<String, Object> map, String field, String command) {
        String value = Resp.optionalString(map.get(field));
        if (value == null || value.isBlank()) {
            throw new FerricStoreException(command + " response is missing " + field);
        }
        return value;
    }

    private static long requiredLong(Map<String, Object> map, String field, String command) {
        Object value = map.get(field);
        if (value == null) {
            throw new FerricStoreException(command + " response is missing " + field);
        }
        return Resp.number(value);
    }

    private static Long optionalLong(Object value, String field) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        String text = Resp.string(value);
        if (text.isEmpty()) {
            return null;
        }
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException error) {
            throw new FerricStoreException(
                    "expected integer for " + field + ", got: " + text, error);
        }
    }

    private static Long optionalPositiveLong(Object value) {
        if (value == null) {
            return null;
        }
        long parsed;
        if (value instanceof Number number) {
            parsed = number.longValue();
        } else {
            String text = Resp.string(value);
            if (text.isEmpty()) {
                return null;
            }
            try {
                parsed = Long.parseLong(text);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return parsed > 0L ? parsed : null;
    }

    record RenewReply(
            TemporaryLoginRenewal renewal, Long serverNowMs, Long remainingMs, Long ttlMs) {}
}
