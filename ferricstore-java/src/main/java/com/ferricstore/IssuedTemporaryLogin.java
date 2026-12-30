package com.ferricstore;

/**
 * One active temporary login returned by {@link FerricStoreClient#listTemporaryLogins()} or {@link
 * FerricStoreClient#listTemporaryLogins(ListTemporaryLoginsOptions)}.
 *
 * <pre>{@code
 * for (IssuedTemporaryLogin login : client.listTemporaryLogins()) {
 *     System.out.println(login.username() + " issued by " + login.issuer() + ": " + login.rules());
 * }
 * }</pre>
 *
 * @param username the temporary login username
 * @param issuer the ACL user that issued this temporary login
 * @param expiresAtMs when the login expires if not renewed, in server epoch milliseconds
 * @param maxExpiresAtMs the hard lifetime ceiling in server epoch milliseconds, or {@code null}
 *     when issued without {@code MAX}
 * @param rules the effective ACL rules string reported by the server
 */
public record IssuedTemporaryLogin(
        String username, String issuer, long expiresAtMs, Long maxExpiresAtMs, String rules) {
    /**
     * Checks that the username, issuer, and timestamps are valid.
     *
     * <pre>{@code
     * IssuedTemporaryLogin entry = new IssuedTemporaryLogin(
     *         "mailer.abc", "scaler", 1_700_000_600_000L, 1_700_003_600_000L, "~acme:* +@worker");
     * }</pre>
     *
     * @throws IllegalArgumentException if {@code username} or {@code issuer} is blank, or a
     *     timestamp is negative
     */
    public IssuedTemporaryLogin {
        FlowValidation.requireText(username, "username");
        FlowValidation.requireText(issuer, "issuer");
        FlowValidation.requireNonNegative(expiresAtMs, "expiresAtMs");
        FlowValidation.requireOptionalNonNegative(maxExpiresAtMs, "maxExpiresAtMs");
        rules = rules == null ? "" : rules;
    }
}
