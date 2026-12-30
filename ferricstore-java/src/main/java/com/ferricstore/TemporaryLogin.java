package com.ferricstore;

/**
 * Credentials for a short-lived ACL user issued by {@link
 * FerricStoreClient#issueTemporaryLogin(IssueTemporaryLoginOptions)}.
 *
 * <p>The password is available directly through {@link #password()} so the caller can hand it to a
 * worker process, while {@link #toString()} always redacts it as {@code [REDACTED]} so accidental
 * logging never exposes the secret.
 *
 * <p>Issue a worker login and connect a scoped client with it:
 *
 * <pre>{@code
 * TemporaryLogin login = client.issueTemporaryLogin(
 *         IssueTemporaryLoginOptions.builder(300)
 *                 .maxSeconds(3_600)
 *                 .name("mailer")
 *                 .type("send-email")
 *                 .rules("~acme:*", "+@worker")
 *                 .build());
 * String uri = "ferrics://" + login.username() + ":" + login.password() + "@flows.example.com:6388";
 * System.out.println("issued " + login + ", self-renew=" + login.canSelfRenew());
 * }</pre>
 *
 * @param username the generated ACL username
 * @param password the generated one-time password; never printed by {@link #toString()}
 * @param expiresAtMs when the login expires if not renewed, in server epoch milliseconds
 * @param maxExpiresAtMs the hard lifetime ceiling in server epoch milliseconds, or {@code null}
 *     when issued without {@code MAX} (in which case self-renewal is disabled)
 */
public record TemporaryLogin(
        String username, String password, long expiresAtMs, Long maxExpiresAtMs) {
    /**
     * Checks that the required fields are present and non-negative.
     *
     * <pre>{@code
     * TemporaryLogin login = new TemporaryLogin("mailer.abc", "secret-token", 1_700_000_600_000L, null);
     * }</pre>
     *
     * @throws IllegalArgumentException if {@code username} or {@code password} is blank, or a
     *     timestamp is negative
     */
    public TemporaryLogin {
        FlowValidation.requireText(username, "username");
        FlowValidation.requireText(password, "password");
        FlowValidation.requireNonNegative(expiresAtMs, "expiresAtMs");
        FlowValidation.requireOptionalNonNegative(maxExpiresAtMs, "maxExpiresAtMs");
    }

    /**
     * Whether this login was issued with a {@code MAX} lifetime and can renew itself with {@code
     * ACL RENEW}.
     *
     * <pre>{@code
     * TemporaryLogin login = client.issueTemporaryLogin(
     *         IssueTemporaryLoginOptions.builder(300)
     *                 .maxSeconds(3_600)
     *                 .rules("~acme:*", "+@worker")
     *                 .build());
     * if (login.canSelfRenew()) {
     *     System.out.println("worker can renew itself until " + login.maxExpiresAtMs());
     * }
     * }</pre>
     *
     * @return {@code true} when {@link #maxExpiresAtMs()} is non-{@code null}
     */
    public boolean canSelfRenew() {
        return maxExpiresAtMs != null;
    }

    /**
     * Returns a string representation with {@link #password()} redacted as {@code [REDACTED]}.
     *
     * <pre>{@code
     * TemporaryLogin login = new TemporaryLogin("mailer.abc", "secret-token", 1_700_000_600_000L, null);
     * System.out.println(login.toString());
     * }</pre>
     *
     * @return a log-safe summary without the raw password
     */
    @Override
    public String toString() {
        return "TemporaryLogin[username="
                + username
                + ", password=[REDACTED], expiresAtMs="
                + expiresAtMs
                + ", maxExpiresAtMs="
                + maxExpiresAtMs
                + "]";
    }
}
